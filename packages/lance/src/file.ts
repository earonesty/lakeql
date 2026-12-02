import {
  LakeqlError,
  type ObjectHead,
  type Row,
  type SharedMemoryCache,
  type TimestampUnit,
  timestampFromEpoch,
} from "lakeql";
import {
  type ByteRange,
  type LanceReadContext,
  type MemoryLease,
  type RangeLease,
  totalBytes,
} from "./io.js";
import {
  type LanceArrayEncoding,
  type LanceColumnMetadata,
  type LanceDataFile,
  type LanceField,
  type LanceFlatEncoding,
  type LanceFragment,
  type LancePage,
  parseColumnMetadata,
  parseFileDescriptor,
} from "./proto.js";

import { readStructuralColumn } from "./structural.js";

const DATA_FILE_FOOTER_BYTES = 40;
const DATA_FILE_METADATA_TAIL_BYTES = 64 * 1024;
const MAGIC = "LANC";

export interface InspectedLanceFile {
  path: string;
  fileSize: number;
  fields: LanceField[];
  schemaMetadata: Record<string, Uint8Array>;
  globalBuffers: ByteRange[];
  columns: LanceColumnMetadata[];
  rowCount: number;
  /** Physical columns omit struct parents in storage 2.1. */
  fieldColumns?: ReadonlyMap<number, number>;
}

/**
 * Retained bytes of a decoded file directory per encoded metadata byte. Protobuf column and
 * page metadata expands into objects, arrays and numbers when decoded; this bounds that growth
 * so a directory can be admitted from its encoded size before it is parsed.
 */
const DIRECTORY_BYTES_PER_ENCODED_BYTE = 8;
const DIRECTORY_BASE_BYTES = 512;
/** Table entry, decoded range, and their slots and range-read planning records. */
const DIRECTORY_RANGE_PLAN_BYTES = 192;
/** Retained global-buffer range and its array slot. */
const DIRECTORY_GLOBAL_BUFFER_BYTES = 64;

/**
 * Open a self-describing Lance file's directory (schema, column and page metadata).
 *
 * `admitDirectory` is called with the directory's estimated retained size after its encoded
 * metadata is located and before any of it is decoded. A caller that keeps the directory
 * resident reserves that size there, so a directory that does not fit fails before it exists.
 */
export async function inspectLanceFile(
  context: LanceReadContext,
  path: string,
  knownFileSize?: number,
  admitDirectory?: (bytes: number) => void,
): Promise<InspectedLanceFile> {
  const fileSize = knownFileSize ?? (await requiredHead(context, path)).size;
  if (fileSize < DATA_FILE_FOOTER_BYTES) {
    corrupt("Lance file is smaller than its footer", { path });
  }
  const metadataTail = await readMetadataTail(context, path, fileSize);
  const rangePlan = context.openReservation();
  try {
    const { footer } = metadataTail;
    if (footer.numGlobalBuffers < 1) {
      corrupt("Self-describing Lance file has no descriptor buffer", { path });
    }
    rangePlan.grow((footer.numGlobalBuffers + footer.numColumns) * DIRECTORY_RANGE_PLAN_BYTES);
    const globalTableRanges = Array.from({ length: footer.numGlobalBuffers }, (_value, index) => ({
      offset: footer.globalBufferOffsets + index * 16,
      length: 16,
    }));
    const columnTableRanges = Array.from({ length: footer.numColumns }, (_value, index) => ({
      offset: footer.columnMetadataOffsets + index * 16,
      length: 16,
    }));
    const tableRanges: ByteRange[] = [...globalTableRanges, ...columnTableRanges];
    const tableLease = rangesCoveredBy(metadataTail.range, tableRanges)
      ? metadataTail.lease
      : await context.readRanges(path, tableRanges, "file_metadata", fileSize);
    let descriptorRange: ByteRange;
    const globalBuffers: ByteRange[] = [];
    const columnRanges: ByteRange[] = [];
    try {
      descriptorRange = readTableRange(
        tableLease,
        tableRanges[0] as ByteRange,
        footer.columnMetadataStart,
        path,
      );
      for (let index = 1; index < footer.numGlobalBuffers; index += 1) {
        globalBuffers.push(
          readTableRange(
            tableLease,
            globalTableRanges[index] as ByteRange,
            footer.columnMetadataStart,
            path,
          ),
        );
      }
      for (let index = 0; index < footer.numColumns; index += 1) {
        columnRanges.push(
          readTableRange(
            tableLease,
            columnTableRanges[index] as ByteRange,
            footer.columnMetadataOffsets,
            path,
          ),
        );
      }
    } finally {
      if (tableLease !== metadataTail.lease) tableLease.release();
    }
    const metadataRanges = [descriptorRange, ...columnRanges];
    const metadataLease = rangesCoveredBy(metadataTail.range, metadataRanges)
      ? metadataTail.lease
      : await context.readRanges(path, metadataRanges, "file_metadata", fileSize);
    try {
      admitDirectory?.(
        DIRECTORY_BASE_BYTES +
          globalBuffers.length * DIRECTORY_GLOBAL_BUFFER_BYTES +
          totalBytes(metadataRanges) * DIRECTORY_BYTES_PER_ENCODED_BYTE,
      );
      const descriptor = parseFileDescriptor(metadataLease.slice(descriptorRange));
      const columns = columnRanges.map((range) => parseColumnMetadata(metadataLease.slice(range)));
      const physicalFields =
        footer.majorVersion === 2
          ? descriptor.fields.filter((field) => field.logicalType !== "struct")
          : descriptor.fields;
      if (physicalFields.length !== columns.length) {
        corrupt("Self-describing Lance schema and column tables have different lengths", {
          path,
          fields: descriptor.fields.length,
          columns: columns.length,
        });
      }
      const derivedRows = columns[0]?.pages.reduce(
        (maximum, page) => Math.max(maximum, page.rowStart + page.length),
        0,
      );
      const rowCount = descriptor.length || derivedRows || 0;
      return {
        path,
        fileSize,
        fields: descriptor.fields,
        schemaMetadata: descriptor.metadata,
        globalBuffers,
        columns,
        rowCount,
        fieldColumns: new Map(physicalFields.map((field, index) => [field.id, index])),
      };
    } finally {
      if (metadataLease !== metadataTail.lease) metadataLease.release();
    }
  } finally {
    metadataTail.lease.release();
    rangePlan.release();
  }
}

export async function readInspectedGlobalBuffer(
  context: LanceReadContext,
  file: InspectedLanceFile,
  index: number,
): Promise<Uint8Array> {
  const range = file.globalBuffers[index];
  if (range === undefined) {
    corrupt("Selected Lance global buffer is absent", {
      path: file.path,
      index,
      globalBuffers: file.globalBuffers.length,
    });
  }
  const lease = await context.readRange(file.path, range, "file_metadata", file.fileSize);
  try {
    return lease.slice(range).slice();
  } finally {
    lease.release();
  }
}

export async function materializeInspectedLanceFileRows(options: {
  context: LanceReadContext;
  file: InspectedLanceFile;
  selections: readonly { field: LanceField; columnIndex: number }[];
  rowOffsets: readonly number[];
}): Promise<Map<number, Row>> {
  const plans: CellPlan[] = [];
  for (const selection of options.selections) {
    const column = options.file.columns[selection.columnIndex];
    if (column === undefined) {
      corrupt("Selected Lance self-described column is absent", {
        path: options.file.path,
        columnIndex: selection.columnIndex,
      });
    }
    for (const rowOffset of options.rowOffsets) {
      if (rowOffset < 0 || rowOffset >= options.file.rowCount) {
        corrupt("Selected Lance self-described row is out of bounds", {
          path: options.file.path,
          rowOffset,
          rowCount: options.file.rowCount,
        });
      }
      const location = findPage(column.pages, rowOffset);
      options.context.stats.pages.add(
        `${options.file.path}:${selection.columnIndex}:${location.index}`,
      );
      plans.push({
        field: selection.field,
        rowOffset,
        page: location.page,
        rowInPage: rowOffset - location.page.rowStart,
      });
    }
  }
  return await executeCellPlans(options.context, options.file.path, options.file.fileSize, plans);
}

export async function materializeFragmentRows(options: {
  context: LanceReadContext;
  root: string;
  fragment: LanceFragment;
  fragmentIndex: number;
  fields: readonly LanceField[];
  select: readonly string[];
  rowOffsets: readonly number[];
}): Promise<Map<number, Row>> {
  const { context, fragment, fragmentIndex, rowOffsets } = options;
  context.stats.fragments.add(fragmentIndex);
  const rows = new Map<number, Row>(rowOffsets.map((offset) => [offset, {}]));
  const fieldByName = new Map(
    options.fields.filter((field) => field.parentId === -1).map((field) => [field.name, field]),
  );
  const projected: LanceField[] = [];
  const childrenByParent = new Map<number, LanceField[]>();
  for (const field of options.fields) {
    const siblings = childrenByParent.get(field.parentId) ?? [];
    siblings.push(field);
    childrenByParent.set(field.parentId, siblings);
  }
  const children = (field: LanceField) => childrenByParent.get(field.id) ?? [];
  const fileSelections = new Map<LanceDataFile, { field: LanceField; columnIndex: number }[]>();
  const add = (field: LanceField, ancestors: Set<number>): void => {
    if (ancestors.has(field.id)) corrupt("Cyclic Lance field hierarchy");
    const location = locateField(fragment, field.id);
    const alias = `field:${field.id}`;
    if (location === undefined) {
      const folded =
        field.logicalType === "struct" &&
        fragment.files.some((file) => file.fileMajorVersion === 2 && file.fileMinorVersion === 1) &&
        children(field).some(
          (child) =>
            locateField(fragment, child.id) !== undefined || child.logicalType === "struct",
        );
      for (const row of rows.values()) row[alias] = folded ? {} : null;
      if (folded)
        for (const child of children(field)) add(child, new Set([...ancestors, field.id]));
      return;
    }
    const selections = fileSelections.get(location.file) ?? [];
    selections.push({ field: { ...field, name: alias }, columnIndex: location.columnIndex });
    fileSelections.set(location.file, selections);
    if (field.logicalType === "struct") {
      const next = new Set([...ancestors, field.id]);
      for (const child of children(field)) add(child, next);
    }
  };
  for (const name of options.select) {
    const field = fieldByName.get(name);
    if (field === undefined) {
      throw new LakeqlError("LAKEQL_UNKNOWN_COLUMN", `Unknown Lance column ${name}`, {
        column: name,
      });
    }
    projected.push(field);
    add(field, new Set());
  }
  await context.runTasks([...fileSelections], async ([file, selections]) => {
    const values = await materializeDataFile({
      context,
      root: options.root,
      file,
      selections,
      fields: options.fields,
      rowOffsets,
    });
    for (const [rowOffset, valuesByColumn] of values) {
      const row = rows.get(rowOffset);
      if (row === undefined) corrupt("Materialized an unexpected Lance row offset", { rowOffset });
      Object.assign(row, valuesByColumn);
    }
  });
  const build = (row: Row, field: LanceField): unknown => {
    const value = row[`field:${field.id}`];
    if (field.logicalType !== "struct" || value === null) return value;
    context.accountDecodedMemory(64);
    return Object.fromEntries(children(field).map((child) => [child.name, build(row, child)]));
  };
  return new Map(
    [...rows].map(([offset, row]) => [
      offset,
      Object.fromEntries(projected.map((field) => [field.name, build(row, field)])),
    ]),
  );
}

async function materializeDataFile(options: {
  context: LanceReadContext;
  root: string;
  file: LanceDataFile;
  fields: readonly LanceField[];
  selections: readonly { field: LanceField; columnIndex: number }[];
  rowOffsets: readonly number[];
}): Promise<Map<number, Row>> {
  const path = joinObjectPath(options.root, "data", options.file.path);
  const fileSize = await resolveFileSize(options.context, path, options.file);
  const metadataTail = await readMetadataTail(options.context, path, fileSize);
  try {
    const { footer } = metadataTail;
    const uniqueColumns = [
      ...new Set(options.selections.map((selection) => selection.columnIndex)),
    ].sort((left, right) => left - right);
    for (const columnIndex of uniqueColumns) {
      if (columnIndex < 0 || columnIndex >= footer.numColumns) {
        corrupt("Lance manifest references an invalid data-file column", {
          path,
          columnIndex,
          numColumns: footer.numColumns,
        });
      }
    }
    const tableRanges = uniqueColumns.map((columnIndex) => ({
      offset: footer.columnMetadataOffsets + columnIndex * 16,
      length: 16,
    }));
    const tableLease = rangesCoveredBy(metadataTail.range, tableRanges)
      ? metadataTail.lease
      : await options.context.readRanges(path, tableRanges, "file_metadata", fileSize);
    const metadataRanges = new Map<number, ByteRange>();
    try {
      for (const columnIndex of uniqueColumns) {
        const entryRange = {
          offset: footer.columnMetadataOffsets + columnIndex * 16,
          length: 16,
        };
        const entry = dataView(tableLease.slice(entryRange));
        const offset = safeU64(entry.getBigUint64(0, true), "column metadata offset");
        const length = safeU64(entry.getBigUint64(8, true), "column metadata length");
        validateContainedRange({ offset, length }, footer.columnMetadataOffsets, path);
        metadataRanges.set(columnIndex, { offset, length });
      }
    } finally {
      if (tableLease !== metadataTail.lease) tableLease.release();
    }
    const selectedMetadataRanges = [...metadataRanges.values()];
    const metadataLease = rangesCoveredBy(metadataTail.range, selectedMetadataRanges)
      ? metadataTail.lease
      : await options.context.readRanges(path, selectedMetadataRanges, "file_metadata", fileSize);
    const metadata = new Map<number, LanceColumnMetadata>();
    try {
      for (const [columnIndex, range] of metadataRanges) {
        metadata.set(columnIndex, parseColumnMetadata(metadataLease.slice(range)));
      }
    } finally {
      if (metadataLease !== metadataTail.lease) metadataLease.release();
      metadataTail.lease.release();
    }
    const cellPlans: CellPlan[] = [];
    for (const selection of options.selections) {
      const column = metadata.get(selection.columnIndex);
      if (column === undefined) corrupt("Missing selected Lance column metadata");
      for (const rowOffset of options.rowOffsets) {
        const pageLocation = findPage(column.pages, rowOffset);
        options.context.stats.pages.add(`${path}:${selection.columnIndex}:${pageLocation.index}`);
        cellPlans.push({
          field: selection.field,
          rowOffset,
          page: pageLocation.page,
          rowInPage: rowOffset - pageLocation.page.rowStart,
        });
      }
    }
    return await executeCellPlans(options.context, path, fileSize, cellPlans, options.fields);
  } catch (cause) {
    metadataTail.lease.release();
    throw cause;
  }
}

interface CellPlan {
  field: LanceField;
  rowOffset: number;
  page: LancePage;
  rowInPage: number;
}

interface FixedCellPlan extends CellPlan {
  flat: LanceFlatEncoding;
  validity?: LanceFlatEncoding;
}

interface BinaryCellPlan extends CellPlan {
  indices: LanceFlatEncoding;
  bytes: LanceFlatEncoding;
  nullAdjustment: bigint;
}

interface FixedListCellPlan extends CellPlan {
  flat: LanceFlatEncoding;
  dimension: number;
  itemLogicalType: "float" | "double";
  validity?: LanceFlatEncoding;
}

interface DictionaryCellPlan extends CellPlan {
  indices: LanceFlatEncoding;
  itemIndices: LanceFlatEncoding;
  itemBytes: LanceFlatEncoding;
  nullAdjustment: bigint;
  numItems: number;
  validity?: LanceFlatEncoding;
}

async function executeCellPlans(
  context: LanceReadContext,
  path: string,
  fileSize: number,
  cellPlans: readonly CellPlan[],
  schema?: readonly LanceField[],
): Promise<Map<number, Row>> {
  const output = new Map<number, Row>();
  const fixed: FixedCellPlan[] = [];
  const fixedLists: FixedListCellPlan[] = [];
  const binary: BinaryCellPlan[] = [];
  const dictionaries: DictionaryCellPlan[] = [];
  const phaseOneRanges: ByteRange[] = [];
  const structural = new Map<LancePage, CellPlan[]>();
  for (const plan of cellPlans) {
    if (plan.page.encoding.kind === "structural") {
      const plans = structural.get(plan.page) ?? [];
      plans.push(plan);
      structural.set(plan.page, plans);
      continue;
    }
    const resolved = resolveCellEncoding(plan.page.encoding);
    if (resolved.kind === "struct") {
      context.accountDecodedMemory(64);
      assignCell(output, plan.rowOffset, plan.field.name, {});
      continue;
    }
    if (resolved.kind === "all_nulls") {
      assignCell(output, plan.rowOffset, plan.field.name, null);
      continue;
    }
    if (resolved.kind === "fixed") {
      validateFlat(resolved.flat, plan.page, plan.field.logicalType);
      const fixedPlan: FixedCellPlan = {
        ...plan,
        flat: resolved.flat,
        ...(resolved.validity === undefined ? {} : { validity: resolved.validity }),
      };
      fixed.push(fixedPlan);
      phaseOneRanges.push(flatRange(plan.page, resolved.flat, plan.rowInPage));
      if (resolved.validity !== undefined) {
        validateValidity(resolved.validity, plan.page);
        phaseOneRanges.push(flatRange(plan.page, resolved.validity, plan.rowInPage));
      }
      continue;
    }
    if (resolved.kind === "fixed_list") {
      const listType = parseFixedSizeListType(plan.field.logicalType);
      if (listType === undefined || listType.dimension !== resolved.dimension) {
        unsupported("Unsupported Lance fixed-size-list logical type", {
          logicalType: plan.field.logicalType,
          encodedDimension: resolved.dimension,
        });
      }
      validateFlat(resolved.flat, plan.page, listType.itemLogicalType);
      const fixedListPlan: FixedListCellPlan = {
        ...plan,
        flat: resolved.flat,
        dimension: resolved.dimension,
        itemLogicalType: listType.itemLogicalType,
        ...(resolved.validity === undefined ? {} : { validity: resolved.validity }),
      };
      fixedLists.push(fixedListPlan);
      phaseOneRanges.push(
        flatRangeSpan(
          plan.page,
          resolved.flat,
          plan.rowInPage * resolved.dimension,
          resolved.dimension,
        ),
      );
      if (resolved.validity !== undefined) {
        validateValidity(resolved.validity, plan.page);
        phaseOneRanges.push(flatRange(plan.page, resolved.validity, plan.rowInPage));
      }
      continue;
    }
    if (resolved.kind === "dictionary") {
      if (plan.field.logicalType !== "string" && plan.field.logicalType !== "large_string") {
        unsupported("Lance dictionary projection is only supported for UTF-8 strings", {
          logicalType: plan.field.logicalType,
        });
      }
      const indexType = unsignedTypeForBits(resolved.indices.bitsPerValue);
      if (indexType === undefined) {
        unsupported("Unsupported Lance dictionary index width", {
          bitsPerValue: resolved.indices.bitsPerValue,
        });
      }
      validateFlat(resolved.indices, plan.page, indexType);
      validateFlat(resolved.itemIndices, plan.page, "uint64");
      validateFlat(resolved.itemBytes, plan.page, "uint8");
      const dictionaryPlan: DictionaryCellPlan = {
        ...plan,
        indices: resolved.indices,
        itemIndices: resolved.itemIndices,
        itemBytes: resolved.itemBytes,
        nullAdjustment: resolved.nullAdjustment,
        numItems: resolved.numItems,
        ...(resolved.validity === undefined ? {} : { validity: resolved.validity }),
      };
      dictionaries.push(dictionaryPlan);
      phaseOneRanges.push(flatRange(plan.page, resolved.indices, plan.rowInPage));
      if (resolved.validity !== undefined) {
        validateValidity(resolved.validity, plan.page);
        phaseOneRanges.push(flatRange(plan.page, resolved.validity, plan.rowInPage));
      }
      continue;
    }
    validateFlat(resolved.indices, plan.page, "uint64");
    validateFlat(resolved.bytes, plan.page, "uint8");
    if (resolved.indices.bitsPerValue !== 64 || resolved.bytes.bitsPerValue !== 8) {
      unsupported("Unsupported Lance 2.0 binary physical encoding", {
        indexBits: resolved.indices.bitsPerValue,
        valueBits: resolved.bytes.bitsPerValue,
      });
    }
    const binaryPlan: BinaryCellPlan = {
      ...plan,
      indices: resolved.indices,
      bytes: resolved.bytes,
      nullAdjustment: resolved.nullAdjustment,
    };
    binary.push(binaryPlan);
    phaseOneRanges.push(flatRange(plan.page, resolved.indices, plan.rowInPage));
    if (plan.rowInPage > 0) {
      phaseOneRanges.push(flatRange(plan.page, resolved.indices, plan.rowInPage - 1));
    }
  }
  const structuralTasks: (() => Promise<void>)[] = [];
  for (const [page, plans] of structural) {
    if (page.encoding.kind !== "structural") corrupt("Missing structural layout");
    // A page can be selected under multiple aliases. Group each physical field
    // separately so columns sharing a metadata object cannot overwrite values.
    const byField = new Map<number, CellPlan[]>();
    for (const plan of plans) {
      const values = byField.get(plan.field.id) ?? [];
      values.push(plan);
      byField.set(plan.field.id, values);
    }
    for (const values of byField.values()) {
      const first = values[0];
      if (first === undefined) continue;
      const byRow = new Map(values.map((plan) => [plan.rowInPage, plan]));
      const layout = page.encoding;
      structuralTasks.push(async () => {
        await readStructuralColumn(
          {
            context,
            path,
            fileSize,
            page,
            layout,
            rows: [...byRow.keys()],
            logicalType: first.field.logicalType,
            retainValues: true,
            decodeFixed: decodeFixedValue,
          },
          (row, value, definition, layers) => {
            const plan = byRow.get(row);
            if (plan === undefined) corrupt("Unexpected structural row");
            assignCell(output, plan.rowOffset, plan.field.name, value);
            if (schema !== undefined) {
              let parentId = plan.field.parentId;
              let threshold = layers[0] === 3 ? 1 : 0;
              for (let i = 1; i < layers.length; i++) {
                const parent = schema.find((field) => field.id === parentId);
                if (parent === undefined || parent.logicalType !== "struct")
                  corrupt("Definition layers disagree with schema");
                if (layers[i] === 3) {
                  if (definition > threshold)
                    assignCell(output, plan.rowOffset, `field:${parent.id}`, null);
                  threshold++;
                }
                parentId = parent.parentId;
              }
              if (parentId !== -1) corrupt("Missing struct definition layers");
            }
          },
        );
      });
    }
  }
  await context.runTasks(structuralTasks, (task) => task());
  const phaseOne = await context.readRanges(path, phaseOneRanges, "data", fileSize);
  const binaryValues: {
    plan: BinaryCellPlan;
    range?: ByteRange;
    isNull: boolean;
  }[] = [];
  const dictionaryValues: { plan: DictionaryCellPlan; index: number }[] = [];
  try {
    for (const plan of fixed) {
      if (
        plan.validity !== undefined &&
        !readBit(phaseOne, flatRange(plan.page, plan.validity, plan.rowInPage), plan.rowInPage)
      ) {
        assignCell(output, plan.rowOffset, plan.field.name, null);
        continue;
      }
      const range = flatRange(plan.page, plan.flat, plan.rowInPage);
      const decoded = decodeFixedValue(
        phaseOne.slice(range),
        plan.flat.bitsPerValue,
        plan.rowInPage,
        plan.field.logicalType,
      );
      context.accountDecodedMemory(estimateDecodedValueBytes(decoded));
      assignCell(output, plan.rowOffset, plan.field.name, decoded);
    }
    for (const plan of fixedLists) {
      if (
        plan.validity !== undefined &&
        !readBit(phaseOne, flatRange(plan.page, plan.validity, plan.rowInPage), plan.rowInPage)
      ) {
        assignCell(output, plan.rowOffset, plan.field.name, null);
        continue;
      }
      const range = flatRangeSpan(
        plan.page,
        plan.flat,
        plan.rowInPage * plan.dimension,
        plan.dimension,
      );
      const bytes = phaseOne.slice(range);
      const valueBytes =
        plan.dimension *
        (plan.itemLogicalType === "float"
          ? Float32Array.BYTES_PER_ELEMENT
          : Float64Array.BYTES_PER_ELEMENT);
      context.accountDecodedMemory(valueBytes);
      const values =
        plan.itemLogicalType === "float"
          ? new Float32Array(plan.dimension)
          : new Float64Array(plan.dimension);
      const view = dataView(bytes);
      for (let index = 0; index < plan.dimension; index += 1) {
        values[index] =
          plan.itemLogicalType === "float"
            ? view.getFloat32(index * 4, true)
            : view.getFloat64(index * 8, true);
      }
      assignCell(output, plan.rowOffset, plan.field.name, values);
    }
    for (const plan of dictionaries) {
      if (
        plan.validity !== undefined &&
        !readBit(phaseOne, flatRange(plan.page, plan.validity, plan.rowInPage), plan.rowInPage)
      ) {
        assignCell(output, plan.rowOffset, plan.field.name, null);
        continue;
      }
      const type = unsignedTypeForBits(plan.indices.bitsPerValue);
      if (type === undefined) corrupt("Validated Lance dictionary index width changed");
      const decodedIndex = decodeFixedValue(
        phaseOne.slice(flatRange(plan.page, plan.indices, plan.rowInPage)),
        plan.indices.bitsPerValue,
        plan.rowInPage,
        type,
      );
      const storedIndex =
        typeof decodedIndex === "bigint" ? safeU64(decodedIndex, "dictionary index") : decodedIndex;
      if (typeof storedIndex !== "number" || storedIndex < 0 || storedIndex > plan.numItems) {
        corrupt("Lance dictionary index is out of bounds", {
          index: storedIndex,
          numItems: plan.numItems,
        });
      }
      if (storedIndex === 0) {
        assignCell(output, plan.rowOffset, plan.field.name, null);
      } else {
        dictionaryValues.push({ plan, index: storedIndex - 1 });
      }
    }
    for (const plan of binary) {
      const endRaw = readFlatU64(phaseOne, plan.page, plan.indices, plan.rowInPage);
      const isNull = plan.nullAdjustment > 0n && endRaw >= plan.nullAdjustment;
      const end = plan.nullAdjustment > 0n ? endRaw % plan.nullAdjustment : endRaw;
      const start =
        plan.rowInPage === 0
          ? 0n
          : binaryOffset(
              readFlatU64(phaseOne, plan.page, plan.indices, plan.rowInPage - 1),
              plan.nullAdjustment,
            );
      if (end < start) corrupt("Lance binary offsets are not monotonic", { path });
      const valueBuffer = pageBuffer(plan.page, plan.bytes);
      const startNumber = safeU64(start, "binary value start");
      const length = safeU64(end - start, "binary value length");
      if (startNumber + length > valueBuffer.length) {
        corrupt("Lance binary value range exceeds its page buffer", {
          start: startNumber,
          length,
          bufferLength: valueBuffer.length,
        });
      }
      binaryValues.push({
        plan,
        isNull,
        ...(isNull || length === 0
          ? {}
          : { range: { offset: valueBuffer.offset + startNumber, length } }),
      });
    }
  } finally {
    phaseOne.release();
  }
  const valueRanges = binaryValues.flatMap((value) =>
    value.range === undefined ? [] : [value.range],
  );
  const phaseTwo =
    valueRanges.length === 0
      ? undefined
      : await context.readRanges(path, valueRanges, "data", fileSize);
  try {
    for (const value of binaryValues) {
      if (value.isNull) {
        assignCell(output, value.plan.rowOffset, value.plan.field.name, null);
      } else {
        const bytes = value.range === undefined ? new Uint8Array() : phaseTwo?.slice(value.range);
        if (bytes === undefined) corrupt("Missing Lance binary value bytes");
        context.accountDecodedMemory(bytes.byteLength);
        const decoded =
          value.plan.field.logicalType === "string" ||
          value.plan.field.logicalType === "large_string"
            ? decodeUtf8(bytes)
            : copyBytes(bytes);
        assignCell(output, value.plan.rowOffset, value.plan.field.name, decoded);
      }
    }
  } finally {
    phaseTwo?.release();
  }
  const dictionaryOffsetRanges = dictionaryValues.flatMap(({ plan, index }) => [
    flatRange(plan.page, plan.itemIndices, index),
    ...(index === 0 ? [] : [flatRange(plan.page, plan.itemIndices, index - 1)]),
  ]);
  const dictionaryOffsets =
    dictionaryOffsetRanges.length === 0
      ? undefined
      : await context.readRanges(path, dictionaryOffsetRanges, "data", fileSize);
  const dictionaryData: { value: (typeof dictionaryValues)[number]; range: ByteRange }[] = [];
  try {
    for (const value of dictionaryValues) {
      if (dictionaryOffsets === undefined) corrupt("Missing Lance dictionary offsets");
      const end = binaryOffset(
        readFlatU64(dictionaryOffsets, value.plan.page, value.plan.itemIndices, value.index),
        value.plan.nullAdjustment,
      );
      const start =
        value.index === 0
          ? 0n
          : binaryOffset(
              readFlatU64(
                dictionaryOffsets,
                value.plan.page,
                value.plan.itemIndices,
                value.index - 1,
              ),
              value.plan.nullAdjustment,
            );
      if (end < start) corrupt("Lance dictionary offsets are not monotonic");
      const buffer = pageBuffer(value.plan.page, value.plan.itemBytes);
      const offset = safeU64(start, "dictionary value start");
      const length = safeU64(end - start, "dictionary value length");
      if (offset + length > buffer.length) {
        corrupt("Lance dictionary value exceeds its page buffer");
      }
      dictionaryData.push({
        value,
        range: { offset: buffer.offset + offset, length },
      });
    }
  } finally {
    dictionaryOffsets?.release();
  }
  const dictionaryBytes =
    dictionaryData.length === 0
      ? undefined
      : await context.readRanges(
          path,
          dictionaryData.map(({ range }) => range),
          "data",
          fileSize,
        );
  try {
    for (const { value, range } of dictionaryData) {
      if (dictionaryBytes === undefined) corrupt("Missing Lance dictionary value bytes");
      const encoded = dictionaryBytes.slice(range);
      context.accountDecodedMemory(encoded.byteLength);
      const decoded = decodeUtf8(encoded);
      assignCell(output, value.plan.rowOffset, value.plan.field.name, decoded);
    }
  } finally {
    dictionaryBytes?.release();
  }
  return output;
}

type ResolvedCellEncoding =
  | { kind: "struct" }
  | { kind: "all_nulls" }
  | { kind: "fixed"; flat: LanceFlatEncoding; validity?: LanceFlatEncoding }
  | {
      kind: "fixed_list";
      flat: LanceFlatEncoding;
      dimension: number;
      validity?: LanceFlatEncoding;
    }
  | {
      kind: "dictionary";
      indices: LanceFlatEncoding;
      itemIndices: LanceFlatEncoding;
      itemBytes: LanceFlatEncoding;
      nullAdjustment: bigint;
      numItems: number;
      validity?: LanceFlatEncoding;
    }
  | {
      kind: "binary";
      indices: LanceFlatEncoding;
      bytes: LanceFlatEncoding;
      nullAdjustment: bigint;
    };

function resolveCellEncoding(
  encoding: LanceArrayEncoding,
  validity?: LanceFlatEncoding,
): ResolvedCellEncoding {
  if (encoding.kind === "struct") {
    if (validity !== undefined) unsupported("Struct parent validity is not supported");
    return { kind: "struct" };
  }
  if (encoding.kind === "nullable") {
    if (encoding.mode === "all_nulls") return { kind: "all_nulls" };
    if (encoding.mode === "no_nulls") return resolveCellEncoding(encoding.values, validity);
    const validityFlat = requireFlat(encoding.validity, "nullable validity");
    return resolveCellEncoding(encoding.values, validityFlat);
  }
  if (encoding.kind === "flat") {
    return {
      kind: "fixed",
      flat: encoding,
      ...(validity === undefined ? {} : { validity }),
    };
  }
  if (encoding.kind === "fixed_size_list") {
    if (encoding.hasValidity) {
      unsupported("Inline Lance fixed-size-list validity is not supported");
    }
    const flat = requireFlat(unwrapNoNulls(encoding.items), "fixed-size-list items");
    return {
      kind: "fixed_list",
      flat,
      dimension: encoding.dimension,
      ...(validity === undefined ? {} : { validity }),
    };
  }
  if (encoding.kind === "dictionary") {
    const items = resolveCellEncoding(encoding.items);
    if (items.kind !== "binary") {
      unsupported("Lance dictionary items must use binary encoding");
    }
    return {
      kind: "dictionary",
      indices: requireFlat(unwrapNoNulls(encoding.indices), "dictionary indices"),
      itemIndices: items.indices,
      itemBytes: items.bytes,
      nullAdjustment: items.nullAdjustment,
      numItems: encoding.numItems,
      ...(validity === undefined ? {} : { validity }),
    };
  }
  if (encoding.kind === "binary") {
    if (validity !== undefined) {
      unsupported("Outer nullable wrappers on Lance binary arrays are not supported");
    }
    return {
      kind: "binary",
      indices: requireFlat(unwrapNoNulls(encoding.indices), "binary offsets"),
      bytes: requireFlat(encoding.bytes, "binary values"),
      nullAdjustment: encoding.nullAdjustment,
    };
  }
  unsupported("Lance constant encodings are not supported for projected row reads");
}

function unwrapNoNulls(encoding: LanceArrayEncoding): LanceArrayEncoding {
  if (encoding.kind !== "nullable") return encoding;
  if (encoding.mode !== "no_nulls") {
    unsupported("Unsupported nullable encoding for Lance binary offsets");
  }
  return encoding.values;
}

function requireFlat(encoding: LanceArrayEncoding, role: string): LanceFlatEncoding {
  if (encoding.kind !== "flat") {
    unsupported(`Lance ${role} must use flat encoding`, { encoding: encoding.kind });
  }
  return encoding;
}

function validateFlat(flat: LanceFlatEncoding, page: LancePage, logicalType: string): void {
  if (flat.bufferType !== 0) {
    unsupported("Lance column/file metadata buffers are not supported for flat values", {
      bufferType: flat.bufferType,
    });
  }
  if (flat.compression !== undefined) {
    unsupported("Compressed Lance 2.0 flat buffers are not supported", {
      compression: flat.compression,
    });
  }
  const expected = bitsForLogicalType(logicalType);
  if (expected !== undefined && flat.bitsPerValue !== expected) {
    unsupported("Lance physical width does not match the projected logical type", {
      logicalType,
      expectedBits: expected,
      actualBits: flat.bitsPerValue,
    });
  }
  pageBuffer(page, flat);
}

function validateValidity(flat: LanceFlatEncoding, page: LancePage): void {
  if (flat.bitsPerValue !== 1) {
    unsupported("Lance validity buffers must use one bit per value", {
      bitsPerValue: flat.bitsPerValue,
    });
  }
  validateFlat(flat, page, "bool");
}

function flatRange(page: LancePage, flat: LanceFlatEncoding, rowInPage: number): ByteRange {
  return flatRangeSpan(page, flat, rowInPage, 1);
}

function flatRangeSpan(
  page: LancePage,
  flat: LanceFlatEncoding,
  firstValue: number,
  valueCount: number,
): ByteRange {
  const buffer = pageBuffer(page, flat);
  const bitOffset = firstValue * flat.bitsPerValue;
  if (!Number.isSafeInteger(bitOffset)) corrupt("Lance flat value offset is too large");
  const firstByte = Math.floor(bitOffset / 8);
  const lastByte = Math.ceil((bitOffset + flat.bitsPerValue * valueCount) / 8);
  if (lastByte > buffer.length) {
    corrupt("Lance flat value exceeds its page buffer", {
      firstValue,
      valueCount,
      bitsPerValue: flat.bitsPerValue,
      bufferLength: buffer.length,
    });
  }
  return { offset: buffer.offset + firstByte, length: lastByte - firstByte };
}

function parseFixedSizeListType(
  logicalType: string,
): { itemLogicalType: "float" | "double"; dimension: number } | undefined {
  const match = /^fixed_size_list:(float|double):(\d+)$/u.exec(logicalType);
  if (match === null) return undefined;
  const dimension = Number(match[2]);
  if (!Number.isSafeInteger(dimension) || dimension <= 0) return undefined;
  return { itemLogicalType: match[1] as "float" | "double", dimension };
}

function unsignedTypeForBits(bits: number): "uint8" | "uint16" | "uint32" | "uint64" | undefined {
  if (bits === 8) return "uint8";
  if (bits === 16) return "uint16";
  if (bits === 32) return "uint32";
  if (bits === 64) return "uint64";
  return undefined;
}

function pageBuffer(page: LancePage, flat: LanceFlatEncoding): ByteRange {
  const offset = page.bufferOffsets[flat.bufferIndex];
  const length = page.bufferSizes[flat.bufferIndex];
  if (offset === undefined || length === undefined) {
    corrupt("Lance encoding references a missing page buffer", {
      bufferIndex: flat.bufferIndex,
      bufferCount: page.bufferOffsets.length,
    });
  }
  return { offset, length };
}

function readFlatU64(
  lease: RangeLease,
  page: LancePage,
  flat: LanceFlatEncoding,
  rowInPage: number,
): bigint {
  const range = flatRange(page, flat, rowInPage);
  return dataView(lease.slice(range)).getBigUint64(0, true);
}

function readBit(lease: RangeLease, range: ByteRange, rowInPage: number): boolean {
  const byte = lease.slice(range)[0] ?? 0;
  return (byte & (1 << (rowInPage % 8))) !== 0;
}

function decodeFixedValue(
  bytes: Uint8Array,
  bitsPerValue: number,
  rowInPage: number,
  logicalType: string,
): unknown {
  const expectedBits = bitsForLogicalType(logicalType);
  if (
    expectedBits !== undefined &&
    bitsPerValue !== expectedBits &&
    !(logicalType === "bool" && bitsPerValue === 8)
  ) {
    corrupt("Primitive physical width does not match logical type", {
      logicalType,
      expectedBits,
      bitsPerValue,
    });
  }
  if (logicalType === "bool") {
    return ((bytes[0] ?? 0) & (1 << (rowInPage % 8))) !== 0;
  }
  const view = dataView(bytes);
  const temporal = parseTemporalType(logicalType);
  if (temporal?.kind === "date32") {
    return new Date(view.getInt32(0, true) * 86_400_000);
  }
  if (temporal?.kind === "timestamp") {
    const raw = view.getBigInt64(0, true);
    const value = temporal.unit === "seconds" ? raw * 1_000n : raw;
    const unit: TimestampUnit = temporal.unit === "seconds" ? "millis" : temporal.unit;
    return timestampFromEpoch(value, unit, temporal.isAdjustedToUTC);
  }
  switch (logicalType) {
    case "int8":
      return view.getInt8(0);
    case "uint8":
      return view.getUint8(0);
    case "int16":
      return view.getInt16(0, true);
    case "uint16":
      return view.getUint16(0, true);
    case "int32":
      return view.getInt32(0, true);
    case "uint32":
      return view.getUint32(0, true);
    case "int64":
      return numberOrBigInt(view.getBigInt64(0, true));
    case "uint64":
      return numberOrBigInt(view.getBigUint64(0, true));
    case "float":
      return view.getFloat32(0, true);
    case "double":
      return view.getFloat64(0, true);
    default:
      unsupported("Unsupported projected Lance scalar type", {
        logicalType,
        bitsPerValue,
      });
  }
}

function bitsForLogicalType(logicalType: string): number | undefined {
  const temporal = parseTemporalType(logicalType);
  if (temporal?.kind === "date32") return 32;
  if (temporal?.kind === "timestamp") return 64;
  switch (logicalType) {
    case "bool":
      return 1;
    case "int8":
    case "uint8":
      return 8;
    case "int16":
    case "uint16":
      return 16;
    case "int32":
    case "uint32":
    case "float":
      return 32;
    case "int64":
    case "uint64":
    case "double":
      return 64;
    case "string":
    case "large_string":
    case "binary":
    case "large_binary":
      return undefined;
    default:
      unsupported("Unsupported projected Lance logical type", { logicalType });
  }
}

function parseTemporalType(logicalType: string):
  | { kind: "date32" }
  | {
      kind: "timestamp";
      unit: "seconds" | TimestampUnit;
      isAdjustedToUTC: boolean;
    }
  | undefined {
  if (logicalType === "date32:day") return { kind: "date32" };
  const match = /^timestamp:(s|ms|us|ns):(.+)$/u.exec(logicalType);
  if (match === null) return undefined;
  const unit = match[1];
  return {
    kind: "timestamp",
    unit: unit === "s" ? "seconds" : unit === "ms" ? "millis" : unit === "us" ? "micros" : "nanos",
    isAdjustedToUTC: match[2] !== "-",
  };
}

function binaryOffset(value: bigint, nullAdjustment: bigint): bigint {
  return nullAdjustment > 0n ? value % nullAdjustment : value;
}

function findPage(
  pages: readonly LancePage[],
  rowOffset: number,
): { page: LancePage; index: number } {
  for (const [index, page] of pages.entries()) {
    if (rowOffset >= page.rowStart && rowOffset < page.rowStart + page.length) {
      return { page, index };
    }
  }
  corrupt("Lance row offset is not covered by a selected column page", { rowOffset });
}

function locateField(
  fragment: LanceFragment,
  fieldId: number,
): { file: LanceDataFile; columnIndex: number } | undefined {
  let found: { file: LanceDataFile; columnIndex: number } | undefined;
  for (const file of fragment.files) {
    if (file.fields.length !== file.columnIndices.length) {
      corrupt("Lance data-file field and column-index tables have different lengths", {
        path: file.path,
      });
    }
    for (const [position, candidate] of file.fields.entries()) {
      if (candidate !== fieldId) continue;
      const columnIndex = file.columnIndices[position];
      if (columnIndex === undefined || columnIndex < 0) continue;
      if (found !== undefined) {
        corrupt("Lance field is supplied by more than one active data file", { fieldId });
      }
      found = { file, columnIndex };
    }
  }
  return found;
}

interface FileFooter {
  columnMetadataStart: number;
  columnMetadataOffsets: number;
  globalBufferOffsets: number;
  numGlobalBuffers: number;
  numColumns: number;
  majorVersion: number;
  minorVersion: number;
}

async function readMetadataTail(
  context: LanceReadContext,
  path: string,
  fileSize: number,
): Promise<{ footer: FileFooter; lease: RangeLease; range: ByteRange }> {
  const tailLength = Math.max(
    DATA_FILE_FOOTER_BYTES,
    Math.min(DATA_FILE_METADATA_TAIL_BYTES, Math.floor(fileSize / 8)),
  );
  const range = {
    offset: fileSize - tailLength,
    length: tailLength,
  };
  const lease = await context.readRange(path, range, "file_metadata", fileSize);
  try {
    const footerRange = {
      offset: fileSize - DATA_FILE_FOOTER_BYTES,
      length: DATA_FILE_FOOTER_BYTES,
    };
    return {
      footer: parseFooter(lease.slice(footerRange), fileSize),
      lease,
      range,
    };
  } catch (cause) {
    lease.release();
    throw cause;
  }
}

function rangesCoveredBy(outer: ByteRange, inner: readonly ByteRange[]): boolean {
  const end = outer.offset + outer.length;
  return inner.every((range) => range.offset >= outer.offset && range.offset + range.length <= end);
}

function parseFooter(bytes: Uint8Array, fileSize: number): FileFooter {
  if (bytes.byteLength !== DATA_FILE_FOOTER_BYTES) corrupt("Truncated Lance data-file footer");
  const view = dataView(bytes);
  const footer = {
    columnMetadataStart: safeU64(view.getBigUint64(0, true), "column metadata start"),
    columnMetadataOffsets: safeU64(view.getBigUint64(8, true), "column metadata table"),
    globalBufferOffsets: safeU64(view.getBigUint64(16, true), "global buffer table"),
    numGlobalBuffers: view.getUint32(24, true),
    numColumns: view.getUint32(28, true),
    majorVersion: view.getUint16(32, true),
    minorVersion: view.getUint16(34, true),
  };
  if (decodeAscii(bytes.subarray(36, 40)) !== MAGIC) corrupt("Invalid Lance data-file magic");
  if (
    !(
      (footer.majorVersion === 0 && footer.minorVersion === 3) ||
      (footer.majorVersion === 2 && footer.minorVersion === 1)
    )
  ) {
    unsupported("Unsupported Lance v2 container version", {
      majorVersion: footer.majorVersion,
      minorVersion: footer.minorVersion,
    });
  }
  const footerOffset = fileSize - DATA_FILE_FOOTER_BYTES;
  if (
    footer.columnMetadataStart > footer.columnMetadataOffsets ||
    footer.columnMetadataOffsets + footer.numColumns * 16 > footer.globalBufferOffsets ||
    footer.globalBufferOffsets + footer.numGlobalBuffers * 16 > footerOffset
  ) {
    corrupt("Lance data-file footer contains out-of-bounds metadata tables");
  }
  return footer;
}

async function resolveFileSize(
  context: LanceReadContext,
  path: string,
  file: LanceDataFile,
): Promise<number> {
  if (file.fileMajorVersion !== 2 || ![0, 1].includes(file.fileMinorVersion)) {
    unsupported("Only Lance data storage versions 2.0 and 2.1 are supported", {
      path,
      fileMajorVersion: file.fileMajorVersion,
      fileMinorVersion: file.fileMinorVersion,
    });
  }
  const size = file.fileSizeBytes || (await requiredHead(context, path)).size;
  if (size < DATA_FILE_FOOTER_BYTES)
    corrupt("Lance data file is smaller than its footer", { path });
  return size;
}

async function requiredHead(context: LanceReadContext, path: string): Promise<ObjectHead> {
  context.check();
  const head = await context.store.head(path);
  context.check();
  if (head === null) {
    throw new LakeqlError("LAKEQL_OBJECT_NOT_FOUND", `Missing Lance object ${path}`, { path });
  }
  return head;
}

function validateContainedRange(range: ByteRange, end: number, path: string): void {
  if (
    range.offset < 0 ||
    range.length < 0 ||
    !Number.isSafeInteger(range.offset + range.length) ||
    range.offset + range.length > end
  ) {
    corrupt("Lance column metadata range is outside the metadata section", {
      path,
      range,
      metadataTableOffset: end,
    });
  }
}

function readTableRange(
  lease: RangeLease,
  tableEntry: ByteRange,
  sectionEnd: number,
  path: string,
): ByteRange {
  const entry = dataView(lease.slice(tableEntry));
  const range = {
    offset: safeU64(entry.getBigUint64(0, true), "metadata offset"),
    length: safeU64(entry.getBigUint64(8, true), "metadata length"),
  };
  validateContainedRange(range, sectionEnd, path);
  return range;
}

function assignCell(
  output: Map<number, Row>,
  rowOffset: number,
  column: string,
  value: unknown,
): void {
  const row = output.get(rowOffset) ?? {};
  row[column] = value;
  output.set(rowOffset, row);
}

function estimateDecodedValueBytes(value: unknown): number {
  if (value === null || value === undefined) return 0;
  if (typeof value === "boolean") return 1;
  if (typeof value === "number" || typeof value === "bigint" || value instanceof Date) {
    return 8;
  }
  if (typeof value === "object") {
    return Object.values(value).reduce(
      (total, child) => total + estimateDecodedValueBytes(child),
      0,
    );
  }
  return 0;
}

function joinObjectPath(...parts: string[]): string {
  return parts
    .flatMap((part) => part.split("/"))
    .filter((part) => part.length > 0)
    .join("/");
}

function numberOrBigInt(value: bigint): number | bigint {
  return value >= BigInt(Number.MIN_SAFE_INTEGER) && value <= BigInt(Number.MAX_SAFE_INTEGER)
    ? Number(value)
    : value;
}

function safeU64(value: bigint, label: string): number {
  if (value > BigInt(Number.MAX_SAFE_INTEGER)) {
    corrupt(`Lance ${label} exceeds JavaScript's safe integer range`, {
      value: value.toString(),
    });
  }
  return Number(value);
}

function dataView(bytes: Uint8Array): DataView {
  return new DataView(bytes.buffer, bytes.byteOffset, bytes.byteLength);
}

function decodeAscii(bytes: Uint8Array): string {
  return String.fromCharCode(...bytes);
}

function decodeUtf8(bytes: Uint8Array): string {
  try {
    return new TextDecoder("utf-8", { fatal: true }).decode(bytes);
  } catch (cause) {
    corrupt("Invalid UTF-8 in Lance string value", {
      cause: cause instanceof Error ? cause.message : String(cause),
    });
  }
}

function copyBytes(bytes: Uint8Array): Uint8Array {
  const copy = new Uint8Array(bytes.byteLength);
  copy.set(bytes);
  return copy;
}

function unsupported(message: string, details: Record<string, unknown> = {}): never {
  throw new LakeqlError("LAKEQL_UNSUPPORTED_LANCE_FEATURE", message, details);
}

function corrupt(message: string, details: Record<string, unknown> = {}): never {
  throw new LakeqlError("LAKEQL_LANCE_READ_ERROR", message, details);
}

/**
 * Fixed-width numeric range projection. Its vector-shape capability is a
 * contiguous row span of non-null numeric primitive columns. Storage 2.0 spans
 * are leased without copies; storage 2.1 mini-blocks populate admitted typed
 * vectors. Nullable output and variable-width types use the cell materializer.
 * Values are valid only during the synchronous consumer call.
 */
export async function withInspectedNumericRange(
  options: {
    context: LanceReadContext;
    file: InspectedLanceFile;
    selections: readonly { field: LanceField; columnIndex: number }[];
    rowStart: number;
    rowCount: number;
    cache?: { store: SharedMemoryCache; namespace: string };
  },
  consume: (value: (column: number, row: number) => number | bigint) => void,
): Promise<void> {
  const { context, file, rowStart, rowCount } = options;
  const end = rowStart + rowCount;
  if (
    !Number.isSafeInteger(rowStart) ||
    !Number.isSafeInteger(rowCount) ||
    rowStart < 0 ||
    rowCount <= 0 ||
    end > file.rowCount
  ) {
    corrupt("Numeric Lance range is outside file rows");
  }
  const cacheKey =
    options.cache === undefined
      ? undefined
      : JSON.stringify([
          options.cache.namespace,
          file.path,
          rowStart,
          rowCount,
          options.selections.map(({ field, columnIndex }) => [
            field.id,
            field.logicalType,
            columnIndex,
          ]),
        ]);
  type Vectors = (Float64Array | BigInt64Array | BigUint64Array)[];
  const cached = cacheKey === undefined ? undefined : options.cache?.store.get<Vectors>(cacheKey);
  const consumeVectors = (vectors: Vectors) =>
    consume((column, row) => {
      if (row < rowStart || row >= end || !Number.isSafeInteger(row))
        corrupt("Numeric range value is outside projected span");
      const value = vectors[column]?.[row - rowStart];
      if (value === undefined) corrupt("Numeric range column is missing");
      return typeof value === "bigint" ? numberOrBigInt(value) : value;
    });
  if (cached !== undefined) {
    context.stats.cacheHits++;
    const memory = context.leaseDecodedMemory(cached.value.reduce((n, v) => n + v.byteLength, 0));
    try {
      context.check();
      consumeVectors(cached.value);
    } finally {
      memory.release();
    }
    return;
  }
  if (cacheKey !== undefined) context.stats.cacheMisses++;
  const retain = (vectors: Vectors) => {
    if (cacheKey !== undefined)
      options.cache?.store.set(
        cacheKey,
        vectors,
        vectors.reduce((n, v) => n + v.byteLength + 64, 128 + cacheKey.length * 2),
      );
  };
  if (
    options.selections.some((selection) =>
      file.columns[selection.columnIndex]?.pages.some(
        (page) => page.encoding.kind === "structural",
      ),
    )
  ) {
    const memory = context.leaseDecodedMemory(rowCount * options.selections.length * 8);
    try {
      const vectors: (Float64Array | BigInt64Array | BigUint64Array)[] = [];
      context.reserveDecodedRows(rowCount);
      const tasks: (() => Promise<void>)[] = [];
      for (const [columnIndex, selection] of options.selections.entries()) {
        const type = selection.field.logicalType;
        if (!["int32", "uint32", "int64", "uint64", "float", "double"].includes(type))
          unsupported("Numeric range projection requires numeric primitive columns");
        const vector =
          type === "int64"
            ? new BigInt64Array(rowCount)
            : type === "uint64"
              ? new BigUint64Array(rowCount)
              : new Float64Array(rowCount);
        vectors[columnIndex] = vector;
        const column = file.columns[selection.columnIndex];
        if (column === undefined) corrupt("Numeric range column is missing");
        let cursor = rowStart;
        while (cursor < end) {
          const located = findPage(column.pages, cursor);
          const page = located.page;
          if (page.encoding.kind !== "structural")
            unsupported("Mixed numeric structural encodings are unsupported");
          const count = Math.min(end, page.rowStart + page.length) - cursor;
          const firstRow = cursor;
          const layout = page.encoding;
          tasks.push(async () => {
            const planning = context.leaseDecodedMemory(64);
            try {
              await readStructuralColumn(
                {
                  context,
                  path: file.path,
                  fileSize: file.fileSize,
                  page,
                  layout,
                  rowRange: { start: firstRow - page.rowStart, count },
                  logicalType: type,
                  retainValues: false,
                  decodeFixed: decodeFixedValue,
                },
                (row, value, definition) => {
                  if (definition !== 0 || (typeof value !== "number" && typeof value !== "bigint"))
                    unsupported("Numeric range projection requires non-null numeric values");
                  const offset = page.rowStart + row - rowStart;
                  if (vector instanceof Float64Array) vector[offset] = Number(value);
                  else vector[offset] = BigInt(value);
                },
              );
            } finally {
              planning.release();
            }
          });
          context.stats.pages.add(`${file.path}:${selection.columnIndex}:${located.index}`);
          cursor += count;
        }
      }
      await context.runTasks(tasks, (task) => task());
      consumeVectors(vectors);
      retain(vectors);
    } finally {
      memory.release();
    }
    return;
  }
  const spans: {
    start: number;
    end: number;
    page: LancePage;
    flat: LanceFlatEncoding;
    field: LanceField;
    range: ByteRange;
    column: number;
  }[] = [];
  const scratch: MemoryLease[] = [];
  try {
    for (const [column, selection] of options.selections.entries()) {
      if (
        !["int32", "uint32", "int64", "uint64", "float", "double"].includes(
          selection.field.logicalType,
        )
      ) {
        unsupported("Numeric range projection requires numeric primitive columns");
      }
      const metadata = file.columns[selection.columnIndex];
      if (metadata === undefined) corrupt("Numeric range column is missing");
      let cursor = rowStart;
      while (cursor < end) {
        const located = findPage(metadata.pages, cursor);
        const resolved = resolveCellEncoding(located.page.encoding);
        if (resolved.kind !== "fixed" || resolved.validity !== undefined) {
          unsupported("Numeric range projection requires non-null fixed-width pages");
        }
        validateFlat(resolved.flat, located.page, selection.field.logicalType);
        const spanEnd = Math.min(end, located.page.rowStart + located.page.length);
        const range = flatRangeSpan(
          located.page,
          resolved.flat,
          cursor - located.page.rowStart,
          spanEnd - cursor,
        );
        scratch.push(context.leaseDecodedMemory(192));
        spans.push({
          start: cursor,
          end: spanEnd,
          page: located.page,
          flat: resolved.flat,
          field: selection.field,
          range,
          column,
        });
        context.stats.pages.add(`${file.path}:${selection.columnIndex}:${located.index}`);
        cursor = spanEnd;
      }
    }
    context.reserveDecodedRows(rowCount);
    const lease = await context.readRanges(
      file.path,
      spans.map((span) => span.range),
      "data",
      file.fileSize,
    );
    try {
      const valueAt = (column: number, row: number) => {
        const span = spans.find(
          (span) => span.column === column && row >= span.start && row < span.end,
        );
        if (span === undefined) corrupt("Numeric range value is outside projected span");
        const range = flatRange(span.page, span.flat, row - span.page.rowStart);
        return decodeFixedValue(
          lease.slice(range),
          span.flat.bitsPerValue,
          row - span.page.rowStart,
          span.field.logicalType,
        ) as number | bigint;
      };
      consume(valueAt);
      // Retention is optional: do not reject a direct-span query just to copy it into a cache.
      const cacheBytes = rowCount * options.selections.length * 8;
      if (cacheKey !== undefined && cacheBytes <= context.availableMemoryBytes) {
        const memory = context.leaseDecodedMemory(cacheBytes);
        try {
          const vectors: Vectors = options.selections.map(({ field }, column) => {
            const vector =
              field.logicalType === "uint64"
                ? new BigUint64Array(rowCount)
                : field.logicalType === "int64"
                  ? new BigInt64Array(rowCount)
                  : new Float64Array(rowCount);
            for (let i = 0; i < rowCount; i++) {
              const value = valueAt(column, rowStart + i);
              if (vector instanceof Float64Array) vector[i] = Number(value);
              else vector[i] = BigInt(value);
            }
            return vector;
          });
          retain(vectors);
        } finally {
          memory.release();
        }
      }
    } finally {
      lease.release();
    }
  } finally {
    for (const lease of scratch) lease.release();
  }
}
