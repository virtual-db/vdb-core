// Package merge implements reads over the merged table (implementation plan
// doc 05 §1, product doc 05 §3): unordered scans, the Delta and Source
// cursors of ordered scans, lookups, and the exact count. The merge rule:
// visible(T) = Source rows whose key is neither touched nor held by the Delta,
// plus the Delta rows.
package merge

import (
	"github.com/virtual-db/vdb-core/internal/txn"
	"github.com/virtual-db/vdb-core/types"
)

// RecordsFunc runs vdb.records.source or vdb.records.merged on one batch. It
// must return as many rows as it was given.
type RecordsFunc func(tx *txn.Tx, def *types.TableDef, cols types.ColumnSet, rows []types.Row) ([]types.Row, error)

// Hooks are the pipeline runs the merge makes per batch, and the event it emits.
type Hooks struct {
	Source      RecordsFunc
	Merged      RecordsFunc
	KeyConflict func(t types.TableID, img types.KeyImage)
}

// Config holds the merge's settings.
type Config struct {
	CountDeclineKeys int // vdb_count_max_shadowed
	KeyBatch         int // vdb_lookup_batch
}

// Merge performs reads. One per environment; safe for concurrent use.
type Merge struct {
	cfg   Config
	hooks Hooks
}

// New returns a Merge.
func New(cfg Config, hooks Hooks) *Merge {
	if cfg.CountDeclineKeys <= 0 {
		cfg.CountDeclineKeys = 100000
	}
	if cfg.KeyBatch <= 0 {
		cfg.KeyBatch = 1000
	}
	return &Merge{cfg: cfg, hooks: hooks}
}

// SetHooks installs the hooks.
func (m *Merge) SetHooks(h Hooks) { m.hooks = h }

func def(tx *txn.Tx, t types.TableID) (*types.TableDef, error) {
	d, ok := tx.Def(t)
	if !ok {
		return nil, &types.Error{Code: types.ErrRefused, Table: t, Msg: "table is not in the catalog of record"}
	}
	return &d, nil
}

// hasSource reports whether a table reads from the Source.
func hasSource(d *types.TableDef, view types.StoredTable) bool {
	if d.Kind != types.Mirrored || d.Source == nil {
		return false
	}
	if view != nil && view.Detached() {
		return false
	}
	return true
}

// indexImage returns a Delta row's image for index idx.
func indexImage(r *types.StoredRow, idx types.IndexID) types.KeyImage {
	if int(idx) < len(r.Images) && r.Images[idx] != nil {
		return r.Images[idx]
	}
	if idx == 0 {
		return r.Image
	}
	return nil
}

func deltaRef(r *types.StoredRow, whole bool) types.RowRef {
	ref := types.RowRef{Origin: types.OriginDelta, PK: types.Key{Image: r.Image}, SourceKey: r.SourceKey}
	if whole {
		ref.Whole = r.Row
	}
	return ref
}

func project(rows []types.Row, cols types.ColumnSet) []types.Row {
	if cols == nil {
		return rows
	}
	out := make([]types.Row, len(rows))
	for i, r := range rows {
		out[i] = types.Project(r, cols)
	}
	return out
}

func batchBytes(rows []types.Row) int {
	n := 0
	for _, r := range rows {
		n += types.RowSize(r)
	}
	return n
}

// locking reports whether a read takes row locks. Such a read sees the newest
// committed rows, not the snapshot: every row is read again after its lock.
func locking(lk *types.ReadLocks) bool { return lk != nil && lk.Row != nil }

// lockStored locks a stored row and returns its newest version, or nil when
// it is gone.
func lockStored(tx *txn.Tx, t types.TableID, r *types.StoredRow, lk *types.ReadLocks) (*types.StoredRow, error) {
	if err := lk.Row(t, types.LockKey(r.SourceKey, r.Image)); err != nil {
		return nil, err
	}
	img := r.Image
	r, err := tx.Newest(t, img)
	if err == nil && lk.Changed != nil && tx.RowChanged(t, img) {
		err = lk.Changed(t)
	}
	if r == nil || err != nil {
		return nil, err
	}
	return r, probe(lk, t, r.Row, nil)
}

// shadows returns the shadow set of a view for a table that needs one.
func shadows(d *types.TableDef, view types.StoredTable) ([]types.KeyImage, error) {
	if view == nil || !d.ShadowsNeeded() {
		return nil, nil
	}
	rows, hidden, err := view.Size()
	if err != nil || rows+hidden == 0 {
		return nil, err
	}
	return view.ShadowImages()
}
