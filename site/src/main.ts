import { javascript } from "@codemirror/lang-javascript";
import { json } from "@codemirror/lang-json";
import { sql } from "@codemirror/lang-sql";
import { HighlightStyle, syntaxHighlighting } from "@codemirror/language";
import { type Extension, Prec } from "@codemirror/state";
import { EditorView, keymap } from "@codemirror/view";
import { tags } from "@lezer/highlight";
import { basicSetup } from "codemirror";
import {
  and,
  between,
  col,
  eq,
  fn,
  gt,
  gte,
  ilike,
  isIn,
  isNull,
  like,
  lit,
  lt,
  lte,
  ne,
  not,
  type ObjectStore,
  or,
} from "lakeql-core";
import { httpStore } from "lakeql-http";
import { createLake } from "../../packages/lakeql/src/sql.js";
import "./styles.css";

declare const __LAKEQL_VERSION__: string;
declare const __PLAYGROUND_SAMPLE_URL__: string;

type Mode = "sql" | "js" | "json";
const installCommand = `npm install lakeql@${__LAKEQL_VERSION__}`;

const DEFAULTS: Record<Mode, string> = {
  sql: `select region, store_id, amount,
  row_number() over (partition by region order by amount desc, store_id asc) as rank_in_region
from input
qualify rank_in_region <= 3
order by region asc, rank_in_region asc`,
  js: `lake.path("sales.parquet")
  .window("rank_in_region", {
    fn: "row_number",
    args: [],
    over: {
      partitionBy: [col("region")],
      orderBy: [{ expr: col("amount"), direction: "desc" }, { expr: col("store_id") }],
    },
  })
  .qualify(lte("rank_in_region", 3))
  .select(["region", "store_id", "amount", "rank_in_region"])
  .orderBy([{ column: "region" }, { column: "rank_in_region" }])
  .toArray()`,
  json: `{
  "version": 1,
  "from": "sales.parquet",
  "select": ["region", "store_id", "amount", "rank_in_region"],
  "windows": {
    "rank_in_region": {
      "fn": "row_number",
      "args": [],
      "over": {
        "partitionBy": [{ "kind": "column", "name": "region" }],
        "orderBy": [
          { "expr": { "kind": "column", "name": "amount" }, "direction": "desc" },
          { "expr": { "kind": "column", "name": "store_id" } }
        ]
      }
    }
  },
  "qualify": {
    "kind": "compare",
    "op": "lte",
    "left": { "kind": "column", "name": "rank_in_region" },
    "right": { "kind": "literal", "value": 3 }
  },
  "orderBy": [{ "column": "region" }, { "column": "rank_in_region" }]
}`,
};

const docs: Record<Mode, string> = { ...DEFAULTS };
let mode: Mode = "sql";

// ---- editor ---------------------------------------------------------------

const highlight = HighlightStyle.define([
  { tag: tagKeyword(), color: "#c6f24e", fontWeight: "700" },
  { tag: tagStrings(), color: "#6ad7e5" },
  { tag: tagNumbers(), color: "#e3b341" },
  { tag: tagComment(), color: "#5b636d", fontStyle: "italic" },
  { tag: tagProp(), color: "#e7ebef" },
  { tag: tagOperator(), color: "#8b949e" },
]);

function tagKeyword() {
  return tags.keyword;
}
function tagStrings() {
  return [tags.string, tags.special(tags.string)];
}
function tagNumbers() {
  return [tags.number, tags.bool, tags.null];
}
function tagComment() {
  return [tags.lineComment, tags.blockComment];
}
function tagProp() {
  return [tags.propertyName, tags.variableName];
}
function tagOperator() {
  return tags.operator;
}

const surfaceTheme = EditorView.theme(
  {
    "&": { color: "#e7ebef", backgroundColor: "transparent", height: "100%" },
    ".cm-content": { caretColor: "#c6f24e" },
    ".cm-scroller": { overflow: "auto" },
    ".cm-gutters": {
      backgroundColor: "transparent",
      borderRight: "1px solid #15181d",
      color: "#5b636d",
    },
    ".cm-activeLine, .cm-activeLineGutter": { backgroundColor: "rgba(255,255,255,0.02)" },
    "&.cm-focused .cm-selectionBackground, ::selection": {
      backgroundColor: "rgba(198,242,78,0.16)",
    },
    ".cm-cursor, .cm-dropCursor": { borderLeftColor: "#c6f24e" },
  },
  { dark: true },
);

function languageFor(m: Mode): Extension {
  if (m === "sql") return sql();
  if (m === "json") return json();
  return javascript();
}

const runKeymap = Prec.highest(
  keymap.of([
    {
      key: "Mod-Enter",
      run: () => {
        void run();
        return true;
      },
    },
  ]),
);

let view: EditorView;

function mountEditor() {
  const parent = document.getElementById("editor");
  if (!parent) return;
  if (view) view.destroy();
  view = new EditorView({
    parent,
    doc: docs[mode],
    extensions: [
      basicSetup,
      languageFor(mode),
      syntaxHighlighting(highlight),
      surfaceTheme,
      runKeymap,
      EditorView.lineWrapping,
    ],
  });
}

// ---- object store with live byte/request instrumentation ------------------

interface Stats {
  bytes: number;
  requests: number;
}

function countingStore(inner: ObjectStore): { store: ObjectStore; stats: Stats } {
  const stats: Stats = { bytes: 0, requests: 0 };
  const store: ObjectStore = {
    async get(path) {
      stats.requests += 1;
      const out = await inner.get(path);
      if (out) stats.bytes += out.byteLength;
      return out;
    },
    async getRange(path, range) {
      stats.requests += 1;
      const out = await inner.getRange(path, range);
      stats.bytes += out.byteLength;
      return out;
    },
    put: inner.put?.bind(inner),
    delete: inner.delete.bind(inner),
    list: inner.list?.bind(inner),
    async head(path) {
      stats.requests += 1;
      return inner.head(path);
    },
  };
  return { store, stats };
}

// A single logical object backs each query mode. Pass the source URL through
// unchanged so encoded paths and query parameters survive HTTP range reads.
const sampleKey = "sales.parquet";

function sourceStore(raw: string): ObjectStore {
  const url = new URL(raw, window.location.href);
  if (url.protocol !== "https:" && url.protocol !== "http:") {
    throw new Error("Enter an HTTP or HTTPS URL for a Parquet file.");
  }
  const objectUrl = new URL(sampleKey, url.origin);
  return httpStore({
    baseUrl: objectUrl.origin,
    async fetch(request, init) {
      if (String(request) !== objectUrl.href) {
        throw new Error("Use the input table to query the configured Parquet file.");
      }
      try {
        return await fetch(url, init);
      } catch (cause) {
        throw new Error(
          "Could not fetch the Parquet file. Check that the URL is reachable and that the server allows this site through CORS.",
          { cause },
        );
      }
    },
  });
}

// ---- run pipelines --------------------------------------------------------

type Row = Record<string, unknown>;
type Lake = ReturnType<typeof createLake>;

function boundLake(lake: Lake) {
  return {
    path: (_name?: string) => lake.path(sampleKey),
    query: (q: Record<string, unknown>) => lake.query({ ...q, from: sampleKey } as never),
  };
}

const jsScope = {
  and,
  between,
  col,
  eq,
  fn,
  gt,
  gte,
  ilike,
  isIn,
  isNull,
  like,
  lit,
  lt,
  lte,
  ne,
  not,
  or,
};

async function runJs(code: string, lake: Lake): Promise<Row[]> {
  const scope: Record<string, unknown> = { ...jsScope, lake: boundLake(lake) };
  const names = Object.keys(scope);
  // The playground evaluates the visitor's own builder expression in a scope
  // limited to the lake and expression helpers — no globals are passed in.
  const factory = new Function(...names, `return (async () => (${code}))();`);
  let result: unknown = await factory(...names.map((n) => scope[n]));
  if (result && typeof (result as { toArray?: unknown }).toArray === "function") {
    result = await (result as { toArray: () => Promise<Row[]> }).toArray();
  }
  if (!Array.isArray(result)) {
    throw new Error("Expression must resolve to rows — end with `.toArray()`.");
  }
  return result as Row[];
}

async function run(): Promise<void> {
  const runBtn = document.querySelector<HTMLButtonElement>("#run");
  if (runBtn?.disabled) return;
  if (runBtn) runBtn.disabled = true;
  runBtn?.classList.add("is-busy");
  hideError();

  const modeAtStart = mode;
  const text = view.state.doc.toString();
  docs[modeAtStart] = text;
  const sourceInput = document.querySelector<HTMLInputElement>("#source-url");
  const started = performance.now();
  let stats: Stats = { bytes: 0, requests: 0 };
  try {
    const source = sourceInput?.value.trim() || __PLAYGROUND_SAMPLE_URL__;
    const counted = countingStore(sourceStore(source));
    stats = counted.stats;
    const lake = createLake({ store: counted.store });
    let rows: Row[];
    if (modeAtStart === "sql") {
      rows = await lake.sql(text, { path: sampleKey }).toArray();
    } else if (modeAtStart === "json") {
      const parsed = JSON.parse(text) as Record<string, unknown>;
      rows = (await lake.query({ ...parsed, from: sampleKey } as never).toArray()) as Row[];
    } else {
      rows = await runJs(text, lake);
    }
    renderResult(rows);
    setGauges(rows.length, stats.bytes, stats.requests, performance.now() - started);
  } catch (error) {
    document.getElementById("result")?.replaceChildren();
    showError(error);
    setGauges(0, stats.bytes, stats.requests, performance.now() - started);
  } finally {
    runBtn?.classList.remove("is-busy");
    if (runBtn) runBtn.disabled = false;
  }
}

// ---- rendering ------------------------------------------------------------

function renderResult(rows: Row[]): void {
  const host = document.getElementById("result");
  if (!host) return;
  if (rows.length === 0) {
    host.innerHTML = `<div class="result__empty">0 rows — the query ran, the predicate matched nothing.</div>`;
    return;
  }
  const cols = Object.keys(rows[0]);
  const head = cols.map((c) => `<th>${escapeHtml(c)}</th>`).join("");
  const body = rows
    .map((r) => {
      const cells = cols
        .map((c) => {
          const v = r[c];
          const numeric = typeof v === "number" || typeof v === "bigint";
          return `<td class="${numeric ? "num" : ""}">${escapeHtml(formatCell(v))}</td>`;
        })
        .join("");
      return `<tr>${cells}</tr>`;
    })
    .join("");
  host.innerHTML = `<table><thead><tr>${head}</tr></thead><tbody>${body}</tbody></table>`;
}

function formatCell(v: unknown): string {
  if (v === null || v === undefined) return "·";
  if (typeof v === "bigint") return v.toString();
  if (typeof v === "object") return JSON.stringify(v);
  return String(v);
}

function setGauges(rows: number, bytes: number, requests: number, ms: number): void {
  setGauge("g-rows", String(rows));
  setGauge("g-bytes", formatBytes(bytes));
  setGauge("g-reqs", String(requests));
  setGauge("g-ms", ms < 10 ? ms.toFixed(1) : Math.round(ms).toString());
}

function setGauge(id: string, value: string): void {
  const el = document.getElementById(id);
  if (!el) return;
  el.textContent = value;
  el.classList.remove("flash");
  void el.offsetWidth;
  el.classList.add("flash");
}

function formatBytes(n: number): string {
  if (n < 1024) return `${n} B`;
  if (n < 1024 * 1024) return `${(n / 1024).toFixed(1)} KB`;
  return `${(n / (1024 * 1024)).toFixed(2)} MB`;
}

function showError(error: unknown): void {
  const el = document.getElementById("error");
  if (!el) return;
  const code = (error as { code?: string })?.code;
  const message = error instanceof Error ? error.message : String(error);
  el.innerHTML = `${code ? `<b>${escapeHtml(code)}</b> ` : "<b>error</b> "}${escapeHtml(message)}`;
  el.hidden = false;
}

function hideError(): void {
  const el = document.getElementById("error");
  if (el) el.hidden = true;
}

function escapeHtml(s: string): string {
  return s.replace(
    /[&<>"']/g,
    (c) => ({ "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;", "'": "&#39;" })[c] as string,
  );
}

// ---- wiring ---------------------------------------------------------------

function setupSwitch(): void {
  const opts = Array.from(document.querySelectorAll<HTMLButtonElement>(".switch__opt"));
  const glide = document.getElementById("switch-glide");

  function moveGlide(active: HTMLButtonElement): void {
    if (!glide) return;
    glide.style.width = `${active.offsetWidth}px`;
    glide.style.transform = `translateX(${active.offsetLeft - 3}px)`;
  }

  opts.forEach((opt) => {
    opt.addEventListener("click", () => {
      if (opt.classList.contains("is-active")) return;
      // Persist the current editor's text under the OUTGOING mode before switching.
      docs[mode] = view.state.doc.toString();
      opts.forEach((o) => {
        o.classList.remove("is-active");
      });
      opt.classList.add("is-active");
      mode = opt.dataset.mode as Mode;
      moveGlide(opt);
      mountEditor();
    });
  });

  const active = opts.find((o) => o.classList.contains("is-active"));
  if (active) requestAnimationFrame(() => moveGlide(active));
}

function setupCopy(): void {
  const btn = document.getElementById("copy-install");
  btn?.addEventListener("click", async () => {
    await navigator.clipboard.writeText(installCommand);
    const prev = btn.textContent;
    btn.textContent = "copied";
    setTimeout(() => {
      btn.textContent = prev;
    }, 1400);
  });
}

function setupVersion(): void {
  const tag = document.getElementById("version-tag");
  if (tag) tag.textContent = `v${__LAKEQL_VERSION__}`;
  const install = document.getElementById("install-cmd");
  if (install) install.textContent = installCommand;
}

document.getElementById("run")?.addEventListener("click", () => void run());
setupVersion();
setupSwitch();
setupCopy();
mountEditor();
// First scan so visitors see live data and gauges immediately.
void run();
