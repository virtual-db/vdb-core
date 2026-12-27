// Package types — storage.go
//
// The storage interface: what the core asks of whatever keeps changed rows.
// The core decides which rows a client sees and which writes are allowed; a
// Storage only keeps rows, their versions and which Source rows they replace.
// It sits below the pipelines: a handler never sees it, and every pipeline
// and event fires the same whichever Storage is used.
//
// internal/delta keeps changed rows in this process. An engine whose own
// database server can keep them supplies its own (StorageProvider).
package types

import "bytes"

// Storage keeps changed rows. Safe for concurrent use.
type Storage interface {
	// Begin opens the storage of one client transaction.
	Begin(info SessionInfo) StorageTx
	// Restore stores writes outside any transaction: a change set restored at
	// start, or one the engine recorded.
	Restore(ws []*Write, seq uint64) error
	// Committed returns a stable read of everything committed.
	Committed() DeltaReader
	Stats() DeltaStats
	// Bytes is the size counted against Config.DeltaMaxBytes.
	Bytes() uint64
}

// StorageTx is one transaction's storage. Every call but Begin's is made by
// the session's goroutine.
type StorageTx interface {
	// Snapshot fixes the committed state that reads see, until DropSnapshot.
	// The core calls it before any other call that reads or writes, and
	// before it opens the Source snapshot, with commits held off.
	Snapshot() error
	DropSnapshot()

	// View returns what a read of table t sees: the transaction's own writes
	// over its snapshot, or with ViewUncommitted every transaction's writes.
	// It is nil when nothing is stored for the table. It does not change when
	// the transaction writes later.
	//
	// With locking, its rows also include those other transactions committed
	// after the snapshot, because a locking read acts on the newest version.
	// A row that stands for a Source row the snapshot does not hide is left
	// out: the merge finds it through that Source row (NewestFor). The caller
	// locks each row and reads it again with Newest. Everything but the rows
	// is as in the snapshot. With ViewUncommitted locking changes nothing.
	View(t TableID, v ReadView, locking bool) (StoredTable, error)
	// Probe returns the answers a write to table t needs, valid until the
	// next Write or Probe.
	Probe(t TableID, v ReadView) (WriteProbe, error)

	// Newest returns the newest version of a stored row: the transaction's
	// own, else the last committed, or nil when it is gone.
	Newest(t TableID, img KeyImage) (*StoredRow, error)
	// NewestFor reports whether the newest state, the transaction's own
	// writes first, hides a Source row, and the committed row that replaced
	// it (nil when it was deleted).
	NewestFor(t TableID, key SourceKey) (hidden bool, row *StoredRow, err error)

	// Write stores one write. The core has already checked it. A Storage that
	// checks unique keys itself returns ErrDuplicateKey here.
	Write(w *Write) error
	// Undo forgets every write after the first n.
	Undo(n int) error
	// Publish makes the writes visible to other transactions as commit seq. A
	// Storage whose server commits with the client's own commit does nothing.
	Publish(seq uint64) error
	// End forgets the transaction, after Publish or to roll it back.
	End()
}

// StoredRow is one changed row. It is never modified once stored.
type StoredRow struct {
	Image     KeyImage   // identity image, or a synthetic row id for tables without a usable key
	Row       Row        // every column of the table, in definition order
	Origin    Origin     // OriginSource when it replaced a Source row
	SourceKey SourceKey  // the Source key it replaced, when Origin is OriginSource
	Images    []KeyImage // one per index, by IndexID; nil for indexes without images
	// HeldKey is the identity key, as the Source encodes it, of a row VDB
	// inserted or moved to that key. A Source row with this key stays hidden
	// (D-33).
	HeldKey SourceKey
}

// RowIter yields stored rows; Next returns nil at the end.
type RowIter interface {
	Next() (*StoredRow, error)
	Close()
}

// StoredTable is one view of a table's changed rows and of the Source rows
// they hide. Calls that ask about many rows take them together, because for
// some storages each call is a message to another process.
type StoredTable interface {
	// Detached reports whether every Source row of the table is hidden.
	Detached() bool
	// Size counts the changed rows and the Source keys they hide.
	Size() (rows, hidden int, err error)

	// Hidden judges rows read from the Source, by key and, when the engine
	// supplied them, by identity image. Its result has one entry per key.
	Hidden(keys []SourceKey, images []KeyImage) ([]Verdict, error)
	// Find looks keys up by identity image.
	Find(keys []Key) ([]Found, error)

	// ByIdentity and ByIndex yield rows in image order within a range; equal
	// index images follow in order of identity image.
	ByIdentity(r ImageRange, dir Direction) (RowIter, error)
	ByIndex(id IndexID, r ImageRange, dir Direction) (RowIter, error)

	// HiddenKeys returns every hidden Source key: those touched, and those a
	// changed row holds (StoredRow.HeldKey), each once.
	HiddenKeys() ([]TouchedInfo, error)
	// ShadowImages returns the image of every key that can hide a Source row:
	// hidden keys that have one, and every changed row.
	ShadowImages() ([]KeyImage, error)
}

// A Storage hides a Source row whose key is a changed row's HeldKey: Hidden
// answers Held, and HiddenKeys and Size include the key.

// Verdict says whether a row read from the Source is hidden.
type Verdict struct {
	Touched bool   // it was updated or deleted
	Count   uint32 // how many identical rows were, for tables without a usable key
	Held    bool   // a changed row holds its identity key; not looked up when Touched
	// By is that row's identity image, when known.
	By KeyImage
}

// Found is the answer for one identity image.
type Found struct {
	Row *StoredRow
	// Hidden: no row, and the Source row with this image was updated or deleted.
	Hidden bool
}

// WriteProbe answers what the write rules ask before a write. The Source's
// side of each question is the core's.
type WriteProbe interface {
	Detached() bool
	// Taken reports, per key, whether a stored row other than self holds it,
	// in the transaction's view or in the newest committed state. A Storage
	// that checks unique keys when it writes may answer false.
	Taken(self KeyImage, keys []UniqueKey) ([]bool, error)
	// Gone reports, per Source key, whether the transaction's view or the
	// newest state hides it.
	Gone(keys []SourceKey) ([]bool, error)
	// Row returns the newest version of a stored row, else the view's.
	Row(img KeyImage) (*StoredRow, error)
}

// UniqueKey is one key value of a row about to be written.
type UniqueKey struct {
	Index    IndexID
	Identity bool // Index is the table's identity key
	Image    KeyImage
}

// WriteKind classifies a Write.
type WriteKind uint8

const (
	// WritePut stores Row. With Old, it replaces that row; when Old is a
	// Source row, that row is hidden from now on.
	WritePut WriteKind = iota
	// WriteRemove removes Old, or hides it when it is a Source row.
	WriteRemove
	// WriteTruncate removes every row and hides every Source row.
	WriteTruncate
	// WriteHide hides Old, a Source row, Count times (restored change sets).
	WriteHide
	// WriteCreateTable, WriteDropTable and WriteVersion follow a definition
	// change of the table.
	WriteCreateTable
	WriteDropTable
	WriteVersion
	// WriteReplaceAll replaces every changed row with Rows and keeps what is
	// hidden, for a definition change that converts rows.
	WriteReplaceAll
)

// Write is one write, in the order the client made it. The core keeps a
// transaction's writes for its change set, so a Storage must not modify one.
type Write struct {
	Kind    WriteKind
	Table   TableID
	Old     *RowRef // Whole is never set: SourceKey holds the whole row then
	Row     *StoredRow
	Rows    []*StoredRow // WriteReplaceAll
	Count   int32        // WriteHide
	Keyless bool         // the table has no usable key: hidden rows are counted
	TKind   TableKind    // the table's kind and version, when it is first stored
	Version uint64
}

// AboveLow reports whether img is at or after the range's low bound.
func (r ImageRange) AboveLow(img KeyImage) bool {
	if len(r.Low) == 0 {
		return true
	}
	if len(img) > len(r.Low) {
		img = img[:len(r.Low)]
	}
	c := bytes.Compare(img, r.Low)
	return c > 0 || (c == 0 && r.LowIncl)
}

// BelowHigh reports whether img is at or before the range's high bound.
func (r ImageRange) BelowHigh(img KeyImage) bool {
	if len(r.High) == 0 {
		return true
	}
	if len(img) > len(r.High) {
		img = img[:len(r.High)]
	}
	c := bytes.Compare(img, r.High)
	return c < 0 || (c == 0 && r.HighIncl)
}

// Contains reports whether img lies within the range.
func (r ImageRange) Contains(img KeyImage) bool { return r.AboveLow(img) && r.BelowHigh(img) }
