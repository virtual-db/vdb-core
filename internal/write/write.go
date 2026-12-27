// Package write implements writes into a transaction's storage (implementation
// plan doc 05 §2, product doc 10): inserts with uniqueness checks against the
// Delta and the Source, updates, deletes, truncate, refusals, and the memory
// check on every growing change. The engine has already taken the locks each
// write needs and run its foreign-key rules (doc 03 §5).
package write

import (
	"bytes"
	"encoding/binary"
	"io"
	"sync/atomic"
	"time"

	"github.com/virtual-db/vdb-core/internal/merge"
	"github.com/virtual-db/vdb-core/internal/txn"
	"github.com/virtual-db/vdb-core/internal/types"
)

// Reserver is the memory guard.
type Reserver interface {
	ReserveFor(conn uint64, n int, kind string) error
}

// Writer performs writes. One per environment; safe for concurrent use.
type Writer struct {
	mem Reserver
}

// rowIDs hands out synthetic identities for Delta rows of tables without a
// usable key. Seeded from the clock so restored rows never collide.
var rowIDs atomic.Uint64

func init() { rowIDs.Store(uint64(time.Now().UnixNano())) }

func syntheticImage() types.KeyImage {
	b := make([]byte, 9)
	b[0] = 'r'
	binary.BigEndian.PutUint64(b[1:], rowIDs.Add(1))
	return b
}

// New returns a Writer.
func New(mem Reserver, _ *merge.Merge) *Writer {
	return &Writer{mem: mem}
}

func def(tx *txn.Tx, t types.TableID) (*types.TableDef, error) {
	d, ok := tx.Def(t)
	if !ok {
		return nil, &types.Error{Code: types.ErrRefused, Table: t, Msg: "table is not in the catalog of record"}
	}
	if d.Kind == types.Provided {
		return nil, &types.Error{Code: types.ErrRefused, Table: t, Msg: "tables of the vdb schema are read-only"}
	}
	return &d, nil
}

func hasSource(d *types.TableDef, p types.WriteProbe) bool {
	return d.Kind == types.Mirrored && d.Source != nil && !p.Detached()
}

func imageAt(images []types.KeyImage, id types.IndexID) types.KeyImage {
	if int(id) < len(images) {
		return images[id]
	}
	return nil
}

func nullIn(row types.Row, cols []uint16) bool {
	for _, c := range cols {
		if int(c) >= len(row) || row[c].Null {
			return true
		}
	}
	return false
}

func project(row types.Row, cols []uint16) []types.Value {
	out := make([]types.Value, len(cols))
	for i, c := range cols {
		if int(c) < len(row) {
			out[i] = row[c]
		}
	}
	return out
}

func (w *Writer) reserve(tx *txn.Tx, n int) error {
	if w.mem == nil {
		return nil
	}
	return w.mem.ReserveFor(tx.Info.ConnID, n, "delta")
}

// Insert inserts rows. images[i] holds the sort image of every index of row
// i, by IndexID. Results are per row, in order, so the engine can report each
// duplicate at the row where it occurs.
func (w *Writer) Insert(tx *txn.Tx, t types.TableID, rows []types.Row, images [][]types.KeyImage) ([]types.WriteResult, error) {
	d, err := def(tx, t)
	if err != nil {
		return nil, err
	}
	results := make([]types.WriteResult, len(rows))

	// Source check of the identity key, batched over every row of the call.
	// The probed table is used only here, before insertOne writes.
	srcDup := make([]bool, len(rows))
	if err := w.sourceDupIdentity(tx, d, t, rows, srcDup); err != nil {
		return nil, err
	}
	return w.insertRows(tx, d, t, rows, images, results, srcDup)
}

// sourceDupIdentity sets srcDup[i] when row i's identity key is held by a
// Source row that neither the view nor the newest state hides.
func (w *Writer) sourceDupIdentity(tx *txn.Tx, d *types.TableDef, t types.TableID, rows []types.Row, srcDup []bool) error {
	p, err := tx.Probe(t)
	if err != nil {
		return err
	}
	if hasSource(d, p) && d.Identity != types.WholeRow {
		cols := d.IdentityColumns()
		var keys []types.SourceKey
		var at []int
		for i, r := range rows {
			if nullIn(r, cols) {
				continue
			}
			keys = append(keys, types.EncodeSourceKey(project(r, cols)))
			at = append(at, i)
		}
		if len(keys) > 0 {
			snap, err := tx.Source()
			if err != nil {
				return err
			}
			ex, err := snap.Exists(t, keys)
			if err != nil {
				return &types.Error{Code: types.ErrSource, Table: t, Msg: err.Error()}
			}
			gone, err := p.Gone(keys)
			if err != nil {
				return err
			}
			for j, e := range ex {
				if e && !gone[j] {
					srcDup[at[j]] = true
				}
			}
		}
	}
	return nil
}

func (w *Writer) insertRows(tx *txn.Tx, d *types.TableDef, t types.TableID, rows []types.Row, images [][]types.KeyImage, results []types.WriteResult, srcDup []bool) ([]types.WriteResult, error) {
	full := false
	for i, row := range rows {
		if full {
			results[i] = types.WriteResult{Err: &types.Error{Code: types.ErrDeltaFull, Table: t, Msg: "the delta memory limit is reached"}}
			continue
		}
		var ims []types.KeyImage
		if i < len(images) {
			ims = images[i]
		}
		if e := w.insertOne(tx, d, row, ims, srcDup[i]); e != nil {
			ce := types.AsError(e)
			if ce.Code == types.ErrLockWaitTimeout || ce.Code == types.ErrDeadlock || ce.Code == types.ErrKilled ||
				ce.Code == types.ErrSource || ce.Code == types.ErrInternal || ce.Code == types.ErrLockMemory {
				return results, ce
			}
			if ce.Code == types.ErrDeltaFull {
				full = true
			}
			results[i] = types.WriteResult{Err: ce, Index: ce.Index}
		}
	}
	return results, nil
}

func (w *Writer) insertOne(tx *txn.Tx, d *types.TableDef, row types.Row, ims []types.KeyImage, srcDup bool) error {
	t := d.ID
	whole := d.Identity == types.WholeRow
	var pk types.KeyImage
	if whole {
		pk = syntheticImage()
	} else {
		pk = imageAt(ims, d.Identity)
		if pk == nil {
			return &types.Error{Code: types.ErrInternal, Table: t, Msg: "insert without an identity key image"}
		}
	}
	if err := w.checkUnique(tx, d, row, ims, nil, nil, srcDup); err != nil {
		return err
	}
	dr := &types.StoredRow{Image: pk, Row: types.CloneRow(row), Origin: types.OriginDelta, Images: cloneImages(ims, pk, d),
		HeldKey: types.HeldKeyOf(d, row)}
	if err := w.reserve(tx, types.RowSize(row)+64*len(ims)); err != nil {
		return err
	}
	return tx.Write(&types.Write{Kind: types.WritePut, Table: t, Row: dr, TKind: d.Kind, Version: d.Version})
}

func cloneImages(ims []types.KeyImage, pk types.KeyImage, d *types.TableDef) []types.KeyImage {
	out := make([]types.KeyImage, len(ims))
	for i, im := range ims {
		if im != nil {
			out[i] = append(types.KeyImage(nil), im...)
		}
	}
	if d.Identity != types.WholeRow && int(d.Identity) < len(out) {
		out[d.Identity] = pk
	}
	return out
}

// checkUnique checks every unique key of a new row version against the
// changed rows (the snapshot view and the newest state) and the Source.
// selfImg and selfKey exclude the row being updated.
func (w *Writer) checkUnique(tx *txn.Tx, d *types.TableDef, row types.Row, ims []types.KeyImage, selfImg types.KeyImage, selfKey types.SourceKey, srcDupPK bool) error {
	p, err := tx.Probe(d.ID)
	if err != nil {
		return err
	}
	isIdentity := func(ix *types.IndexDef) bool { return ix.ID == d.Identity && d.Identity != types.WholeRow }
	checked := func(ix *types.IndexDef) bool { return (ix.Unique || ix.Primary) && !nullIn(row, ix.Columns) }
	keys := make([]types.UniqueKey, 0, len(d.Indexes))
	for i := range d.Indexes {
		ix := &d.Indexes[i]
		if img := imageAt(ims, ix.ID); img != nil && checked(ix) {
			keys = append(keys, types.UniqueKey{Index: ix.ID, Identity: isIdentity(ix), Image: img})
		}
	}
	taken, err := p.Taken(selfImg, keys)
	if err != nil {
		return err
	}
	source := hasSource(d, p)
	// Index by index, changed rows first, so the first key violated is reported.
	for i := range d.Indexes {
		ix := &d.Indexes[i]
		if !checked(ix) {
			continue
		}
		dup := false
		if len(keys) > 0 && keys[0].Index == ix.ID {
			dup = taken[0]
			keys, taken = keys[1:], taken[1:]
		}
		if !dup && source {
			switch {
			case !isIdentity(ix):
				dup, err = w.sourceHas(tx, d, p, ix, row, selfKey)
			case selfKey == nil:
				dup = srcDupPK
			case !bytes.Equal(types.EncodeSourceKey(project(row, ix.Columns)), selfKey):
				// An update that changes the identity key: ask the Source.
				dup, err = w.sourceHas(tx, d, p, ix, row, selfKey)
			}
			if err != nil {
				return err
			}
		}
		if dup {
			return &types.Error{Code: types.ErrDuplicateKey, Table: d.ID, Index: ix.ID, Msg: "Duplicate entry for key '" + ix.Name + "'"}
		}
	}
	return nil
}

// sourceHas reports whether a Source row other than selfKey, not hidden,
// holds the values of index ix.
func (w *Writer) sourceHas(tx *txn.Tx, d *types.TableDef, p types.WriteProbe, ix *types.IndexDef, row types.Row, selfKey types.SourceKey) (bool, error) {
	snap, err := tx.Source()
	if err != nil {
		return false, err
	}
	cur, err := snap.ByColumns(d.ID, ix.Columns, []types.Row{project(row, ix.Columns)}, nil)
	if err != nil {
		return false, &types.Error{Code: types.ErrSource, Table: d.ID, Msg: err.Error()}
	}
	defer cur.Close()
	for {
		sr, err := cur.Next(100)
		keys := make([]types.SourceKey, len(sr.Rows))
		copy(keys, sr.Keys)
		gone, gerr := p.Gone(keys)
		if gerr != nil {
			return false, gerr
		}
		for i, key := range keys {
			if !gone[i] && (selfKey == nil || !bytes.Equal(key, selfKey)) {
				return true, nil
			}
		}
		if err == io.EOF || len(sr.Rows) == 0 {
			return false, nil
		}
		if err != nil {
			return false, &types.Error{Code: types.ErrSource, Table: d.ID, Msg: err.Error()}
		}
	}
}

func equalityProven(d *types.TableDef) bool {
	if d.Identity == types.WholeRow {
		return true
	}
	ix := d.Index(d.Identity)
	return ix == nil || ix.EqualityProven
}

func refusedCollation(d *types.TableDef) error {
	return &types.Error{Code: types.ErrRefused, Table: d.ID,
		Msg: "table " + d.QualifiedName() + " has an identity key not proven for equality; updates and deletes of Source rows are refused (D-62)"}
}

// storedRow returns the changed row a reference names, or nil: a Source row,
// or one that is gone.
func storedRow(tx *txn.Tx, t types.TableID, ref types.RowRef) (*types.StoredRow, error) {
	if ref.Origin != types.OriginDelta {
		return nil, nil
	}
	p, err := tx.Probe(t)
	if err != nil {
		return nil, err
	}
	return p.Row(ref.PK.Image)
}

// replaced is the old row as a Write records it: a Source row of a table
// without a usable key is named by its whole content.
func replaced(d *types.TableDef, old types.RowRef) *types.RowRef {
	if old.Origin == types.OriginSource && d.Identity == types.WholeRow {
		old.PK.Image, old.SourceKey = nil, types.EncodeSourceKey(old.Whole)
	}
	old.Whole = nil
	return &old
}

// Update replaces a row (doc 05 §2.2).
func (w *Writer) Update(tx *txn.Tx, t types.TableID, old types.RowRef, row types.Row, images []types.KeyImage) error {
	d, err := def(tx, t)
	if err != nil {
		return err
	}
	whole := d.Identity == types.WholeRow
	if old.Origin == types.OriginSource && !equalityProven(d) {
		return refusedCollation(d)
	}
	prev, err := storedRow(tx, t, old)
	if err != nil {
		return err
	}
	var newImg types.KeyImage
	if whole {
		if prev != nil {
			newImg = prev.Image
		} else {
			newImg = syntheticImage()
		}
	} else {
		newImg = imageAt(images, d.Identity)
		if newImg == nil {
			return &types.Error{Code: types.ErrInternal, Table: t, Msg: "update without an identity key image"}
		}
	}
	selfImg := old.PK.Image
	if prev != nil {
		selfImg = prev.Image
	}
	if err := w.checkUnique(tx, d, row, images, selfImg, old.SourceKey, false); err != nil {
		return err
	}
	if err := w.reserve(tx, types.RowSize(row)+64*len(images)); err != nil {
		return err
	}
	nr := &types.StoredRow{Image: newImg, Row: types.CloneRow(row), Origin: types.OriginDelta, Images: cloneImages(images, newImg, d)}
	was := replaced(d, old)
	switch {
	case old.Origin == types.OriginSource:
		nr.Origin, nr.SourceKey = types.OriginSource, was.SourceKey
	case prev != nil:
		nr.Origin, nr.SourceKey = prev.Origin, prev.SourceKey
	default:
		// The old row is already gone: the change set names no second removal.
		was = nil
	}
	// A row VDB inserted holds its key; so does a Source row moved to another.
	// Images, not bytes, say whether it moved: they follow the collation.
	if nr.Origin == types.OriginDelta || len(old.PK.Image) > 0 && !bytes.Equal(newImg, old.PK.Image) || prev != nil && prev.HeldKey != nil {
		nr.HeldKey = types.HeldKeyOf(d, row)
	}
	return tx.Write(&types.Write{Kind: types.WritePut, Table: t, Old: was, Row: nr, Keyless: whole, TKind: d.Kind, Version: d.Version})
}

// Delete removes a row (doc 05 §2.2).
func (w *Writer) Delete(tx *txn.Tx, t types.TableID, old types.RowRef) error {
	d, err := def(tx, t)
	if err != nil {
		return err
	}
	if old.Origin == types.OriginSource && !equalityProven(d) {
		return refusedCollation(d)
	}
	was := replaced(d, old)
	if old.Origin == types.OriginSource {
		if err := w.reserve(tx, len(was.SourceKey)+64); err != nil {
			return err
		}
	}
	return tx.Write(&types.Write{Kind: types.WriteRemove, Table: t, Old: was, Keyless: d.Identity == types.WholeRow, TKind: d.Kind, Version: d.Version})
}

// Truncate detaches a mirrored table and clears its Delta rows and touched
// keys; the change is recorded in the change set (doc 05 §2.3).
// DeleteAll empties table t for a DELETE without WHERE (SD-1): the same
// Delta change as Truncate, which hides the Source and is undone by statement
// or transaction rollback, but no catalog change, so the table keeps its kind
// and version (and the engine its AUTO_INCREMENT).
func (w *Writer) DeleteAll(tx *txn.Tx, t types.TableID) error {
	d, err := def(tx, t)
	if err != nil {
		return err
	}
	return tx.Write(&types.Write{Kind: types.WriteTruncate, Table: t, TKind: d.Kind, Version: d.Version})
}

func (w *Writer) Truncate(tx *txn.Tx, t types.TableID) error {
	d, err := def(tx, t)
	if err != nil {
		return err
	}
	if err := tx.Write(&types.Write{Kind: types.WriteTruncate, Table: t, TKind: d.Kind, Version: d.Version}); err != nil {
		return err
	}
	if d.Kind == types.Mirrored {
		tx.Stage(types.CatalogChange{Kind: types.DetachTable, ID: t})
	}
	return nil
}
