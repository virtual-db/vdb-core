# The Delta

The Delta is everything an environment changed. The merge, the write rules, the pipelines, the events and the plug-ins
reach it only through one interface, `Storage` (`internal/types/storage.go`), so where the rows are kept is a separate
matter from what they mean.

## The storage interface

| Type | What it is |
|---|---|
| `Storage` | Every table's changed rows: `Begin` a transaction, `Restore` a change set at start, `Committed` for readers of the committed state, `Stats` and `Bytes` |
| `StorageTx` | One transaction: its snapshot, `View` for reads, `Probe` for the questions a write asks, `Newest` for locking reads, `Write`, `Undo` for savepoints, `Publish` and `End` |
| `StoredTable` | One table as a read sees it: which Source rows are hidden, rows by image, rows in index order |
| `Write` | One change: the row it replaces and the new row, or a truncate and the like |

A storage only keeps rows and answers questions about them. It never merges them with the Source: that is `internal/merge`.
The core keeps each transaction's writes itself to build the change set, so the pipelines and events do not depend on
the storage.

An engine whose database server keeps the changed rows implements `StorageProvider`. Without one the core uses
`internal/delta`, which keeps them in this process's memory and is described below. `tests/storage_test.go` holds a second,
very simple storage, and the package's tests run on both.

## The in-memory storage, per table

| Tree | Ordered by | Holds |
|---|---|---|
| rows | identity image | Delta rows: every column, origin (Source or Delta), the Source key it replaced, the image of every index |
| touched | Source key bytes | Source rows updated or deleted; for tables without a usable key, a count of identical rows gone (D-10) |
| touched by image | identity image | The same, when the engine supplied the image |
| index *i* | (index image, identity image) | One entry per Delta row per index |

Images are the engine's sort images (MySQL's `Field::make_sort_key`); the core compares them as bytes and never
builds one. Range bounds compare as prefixes, so a bound on fewer key parts covers every longer key.

## Snapshots and transactions

Every tree is a `tidwall/btree` B-tree whose `Copy()` is copy-on-write. The committed state is a `Root` of trees that
are never mutated after publication. A transaction writes into a `Draft` forked from its snapshot root and records
each write; a commit re-applies the writes to the current trees under the commit lock, so commits of other
rows in between are kept. Savepoints are write counts: undoing replays the earlier writes over the base. A cursor works on
its own copy of the trees, so it never sees writes made after it opened.

## The merge rule

visible(T) = Source rows whose key is neither touched nor held by a Delta row, plus the Delta rows. Unordered scans
filter Source pages by touched key bytes; ordered scans give the engine two cursors to interleave; lookups answer from
the Delta first; `COUNT(*)` is the Source count minus touched keys still on the Source plus the Delta's rows.

## Memory

Each tree entry is accounted in its table's state; the memory guard decides with the resident memory of every
process, keeping `MemoryReserve` free, and refuses a growing write with `ErrDeltaFull`, which the engine maps to its own error (1114 in the MySQL engine).
