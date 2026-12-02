# lakeql-lance

## 0.4.0

### Minor Changes

- 7458488: Search official Lance `INVERTED` full-text indexes from browsers and workers: BM25-ranked match (OR/AND, fuzzy, prefix), phrase, and boolean queries through `LanceDataset.ftsIndexes()` and `searchRows()`. The reader decodes Lance's FST token sets, bit-packed posting blocks, and positions with bounded range requests, reproduces the index's English analyzer pipeline (including a Snowball stemmer and ASCII folding), skips rows deleted after indexing, and streams postings in bounded, columnar batches into a top-k heap so memory is admitted before allocation and never grows with match count. Index file directories and the per-partition query plan are reserved before they are built (`search.directoryBytes`, `search.planBytes`), range readers charge read plans and every returned container, rows deleted after indexing are filtered while ranking so one scan returns the final result without rescoring, the corpus token total is summed lazily in parallel chunks (never for absent terms), and query analysis is charged as it runs. Rankings and scores are verified against pylance 8.0.0, and deterministic network-wave tests bound dependent round trips, requests, bytes, and memory.

## 0.3.1

### Patch Changes

- 1595bec: Load overlapping R-tree pages in bounded concurrent waves, parallelize structural column/page projection, share page-directory reads within each operation, and cache decoded spatial metadata and numeric pages by snapshot. Add deterministic network-wave regression checks for latency dependencies, I/O amplification, pruning, concurrency, and memory limits.

## 0.3.0

### Minor Changes

- 188cd59: Read official Lance R-tree indexes for exact spatial predicates over native GeoArrow XY points, with bounded numeric range traversal, snapshot fragment coverage checks, and projected struct support. Support unchanged default pylance 8 GeoParquet conversions through storage 2.1 primitive/struct decoding and snapshot-pinned physical row addresses, with an official LFS fixture.

### Patch Changes

- Updated dependencies [e70ccd1]
- Updated dependencies [17646ef]
- Updated dependencies [eb5afd6]
- Updated dependencies [a15f6f6]
  - lakeql@0.9.0

## 0.2.3

### Patch Changes

- Make a zero-byte decoded index cache disable cache allocation, and support package-specific trusted-publishing release tags.

## 0.2.2

### Patch Changes

- 8f30aef: Reduce object-storage requests for exact B-tree lookups by materializing candidate pages once, searching their sorted keys locally, reusing index metadata already fetched with the manifest, coalescing bounded Lance metadata tails, and retaining decoded lookup/page state in a configurable snapshot-scoped byte cache.

## 0.2.1

### Patch Changes

- 02ce9da: Resolve storage-version-2.0 rows through ordered physical column page spans, enabling bounded reads across multi-page columns including official B-tree index data.

## 0.2.0

### Minor Changes

- f7e1c58: Add snapshot-safe projected materialization for stable Lance row IDs through bounded
  object-store range reads, a broad scalar/binary/date/timestamp type matrix, sparse
  deletion vectors, bounded official BTree exact-key and range lookup, and typed Lance
  compatibility and snapshot errors. Add bounded IVF_FLAT vector search for L2,
  cosine, and dot metrics with explicit dimension, partition, and candidate limits.
  Support Lance dictionary-encoded UTF-8 projections and add a reproducible public
  USPTO scattered-row HTTP range benchmark with physical I/O reporting.

### Patch Changes

- Depend on the public `lakeql` host package instead of the private, unpublished
  `lakeql-core` workspace so the Lance and WebGPU plugins install from npm with a
  single compatible LakeQL runtime.
- Updated dependencies [f7e1c58]
- Updated dependencies [f8a4d39]
  - lakeql@0.8.0

## 0.1.0

### Minor Changes

- Add snapshot-coupled, projected materialization of stable Lance row IDs from
  storage-version 2.0 datasets through bounded object-store range reads.
- Support the official fixed-width scalar, binary, date, timestamp, nullable,
  and sparse Arrow deletion-file representations.
- Discover official version-0 Lance BTree indexes and perform bounded exact-key
  lookup, including duplicate keys and multi-page binary search, before composing
  matched stable IDs with projected row materialization.
- Read inclusive, exclusive, and one-sided BTree ranges in index order with
  pre-materialization output-budget enforcement.
- Search official vector-index V3 IVF_FLAT layouts with bounded centroid
  selection and chunked L2, cosine, or dot scoring, then materialize projected
  rows in distance order.
- Materialize low-cardinality UTF-8 columns stored with Lance dictionary encoding,
  including null sentinels, with official Node and workerd fixtures.
- Add a reproducible public-USPTO conversion and scattered-row HTTP range benchmark
  with physical I/O statistics and full-object-read enforcement.
