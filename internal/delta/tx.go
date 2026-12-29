// Package delta — tx.go
//
// One transaction's storage (types.StorageTx): its snapshot root, its draft,
// and the newest committed state that locking reads and unique checks need.
package delta

import (
	"bytes"
	"sync"

	"github.com/virtual-db/vdb-core/types"
)

// tx is used by its session's goroutine; mu guards the draft for
// uncommitted-view readers in other sessions.
type tx struct {
	s    *Store
	root *Root

	mu    sync.Mutex
	draft *Draft

	own      map[types.TableID]map[string]bool // identity images this tx wrote
	ownTouch map[types.TableID]map[string]bool // Source keys this tx touched

	probe probe
}

var _ types.StorageTx = (*tx)(nil)

// Begin opens a transaction.
func (s *Store) Begin(types.SessionInfo) types.StorageTx {
	t := &tx{s: s}
	s.openMu.Lock()
	s.open[t] = true
	s.openMu.Unlock()
	return t
}

// End forgets the transaction and its draft.
func (t *tx) End() {
	t.mu.Lock()
	t.draft = nil
	t.mu.Unlock()
	t.s.openMu.Lock()
	delete(t.s.open, t)
	t.s.openMu.Unlock()
}

// Snapshot takes the committed root and puts earlier writes on top of it.
func (t *tx) Snapshot() error {
	root := t.s.Snapshot()
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.draft != nil && t.draft.Base() != root {
		d, err := t.draft.Rebase(root)
		if err != nil {
			return err
		}
		t.draft = d
	}
	t.root = root
	return nil
}

func (t *tx) DropSnapshot() { t.root = nil }

// table is the transaction's own table, or the snapshot's: the live one, not
// a copy. Neither it nor an iterator over it may be held across a write.
//
// A Copy() marks every tree of the draft's table as shared, so the draft's
// next write copies the whole root-to-leaf path in each tree. Point questions
// asked once per written row therefore use this and not View.
func (t *tx) table(id types.TableID, v types.ReadView) (*Table, error) {
	if v == types.ViewUncommitted {
		return t.s.uncommitted(id)
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.draft != nil {
		return t.draft.Table(id), nil
	}
	return t.root.Table(id), nil
}

// View returns a stable copy of the transaction's table.
func (t *tx) View(id types.TableID, v types.ReadView, locking bool) (types.StoredTable, error) {
	tb, err := t.table(id, v)
	if err != nil {
		return nil, err
	}
	if tb != nil {
		tb = tb.Copy()
	}
	if locking && v != types.ViewUncommitted {
		if latest := t.s.Snapshot().Table(id); latest != nil && latest != t.root.Table(id) {
			return &lockingView{view: tb, newer: latest.Copy()}, nil
		}
	}
	if tb == nil {
		return nil, nil
	}
	return tb, nil
}

// uncommitted builds the uncommitted view of a table: the current committed
// state overlaid with every open transaction's writes to it. The engine's row
// locks ensure at most one uncommitted version per row.
func (s *Store) uncommitted(id types.TableID) (*Table, error) {
	root := s.Snapshot()
	s.openMu.Lock()
	txs := make([]*tx, 0, len(s.open))
	for o := range s.open {
		txs = append(txs, o)
	}
	s.openMu.Unlock()
	d := root.Fork()
	for _, o := range txs {
		var ws []*types.Write
		o.mu.Lock()
		if o.draft != nil {
			for _, w := range o.draft.Ops() {
				if w.Table == id {
					ws = append(ws, w)
				}
			}
		}
		o.mu.Unlock()
		for _, w := range ws {
			if err := d.Apply(w); err != nil {
				return nil, err
			}
		}
	}
	return d.Table(id), nil
}

func (t *tx) draftTable(id types.TableID) *Table {
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.draft == nil {
		return nil
	}
	return t.draft.Table(id)
}

// Newest returns the transaction's own version of a row, else the last
// committed one, not the snapshot's (product doc 05 §3.2).
func (t *tx) Newest(id types.TableID, img types.KeyImage) (*types.StoredRow, error) {
	return t.newest(id, img), nil
}

func (t *tx) newest(id types.TableID, img types.KeyImage) *types.StoredRow {
	tb := t.s.Snapshot().Table(id)
	if t.own[id][string(img)] {
		if own := t.draftTable(id); own != nil {
			tb = own
		}
	}
	if tb == nil || img == nil {
		return nil
	}
	r, _ := tb.Get(img)
	return r
}

func (t *tx) hides(id types.TableID, key types.SourceKey) bool {
	tb := t.s.Snapshot().Table(id)
	if t.ownTouch[id][string(key)] {
		if own := t.draftTable(id); own != nil {
			tb = own
		}
	}
	if tb == nil || key == nil {
		return false
	}
	_, touched := tb.IsTouched(key)
	return touched
}

// NewestFor finds the committed row that replaced a Source row.
func (t *tx) NewestFor(id types.TableID, key types.SourceKey) (bool, *types.StoredRow, error) {
	if !t.hides(id, key) {
		return false, nil, nil
	}
	latest := t.s.Snapshot().Table(id)
	if latest == nil {
		return true, nil, nil
	}
	r, _ := latest.FindBySourceKey(key)
	return true, r, nil
}

var _ types.SnapshotChanges = (*tx)(nil)

// RowChanged reports whether another transaction committed an insert, change
// or delete of this row after the snapshot.
func (t *tx) RowChanged(id types.TableID, img types.KeyImage) bool {
	if t.root == nil || img == nil || t.own[id][string(img)] {
		return false
	}
	get := func(tb *Table) *types.StoredRow {
		if tb == nil {
			return nil
		}
		r, _ := tb.Get(img)
		return r
	}
	return get(t.root.Table(id)) != get(t.s.Snapshot().Table(id))
}

// SourceRowChanged reports whether another transaction committed a change to
// this Source row after the snapshot.
func (t *tx) SourceRowChanged(id types.TableID, key types.SourceKey) bool {
	if t.root == nil || key == nil || t.ownTouch[id][string(key)] {
		return false
	}
	touched := func(tb *Table) bool {
		if tb == nil {
			return false
		}
		_, ok := tb.IsTouched(key)
		return ok
	}
	return !touched(t.root.Table(id)) && touched(t.s.Snapshot().Table(id))
}

// Write applies a write to the draft.
func (t *tx) Write(w *types.Write) error {
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.draft == nil {
		t.draft = t.root.Fork()
	}
	if err := t.draft.Apply(w); err != nil {
		return err
	}
	t.noteOwn(w)
	return nil
}

// Undo replays the first n writes over the draft's base.
func (t *tx) Undo(n int) error {
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.draft == nil || n >= len(t.draft.Ops()) {
		return nil
	}
	if err := t.draft.Restore(Mark(n)); err != nil {
		return err
	}
	t.own, t.ownTouch = nil, nil
	for _, w := range t.draft.Ops() {
		t.noteOwn(w)
	}
	return nil
}

// Publish applies the draft's writes to the committed state.
func (t *tx) Publish(seq uint64) error {
	var ws []*types.Write
	if t.draft != nil {
		ws = t.draft.Ops()
	}
	return t.s.Publish(ws, seq)
}

func (t *tx) noteOwn(w *types.Write) {
	if w.Kind > types.WriteRemove {
		return
	}
	if w.Old != nil {
		if w.Old.Origin == types.OriginSource {
			note(&t.ownTouch, w.Table, w.Old.SourceKey)
		} else {
			note(&t.own, w.Table, w.Old.PK.Image)
		}
	}
	if w.Row != nil {
		note(&t.own, w.Table, w.Row.Image)
	}
}

func note[K ~[]byte](m *map[types.TableID]map[string]bool, id types.TableID, k K) {
	if *m == nil {
		*m = map[types.TableID]map[string]bool{}
	}
	if (*m)[id] == nil {
		(*m)[id] = map[string]bool{}
	}
	(*m)[id][string(k)] = true
}

// ── writes' questions ──

// probe is the transaction's one WriteProbe; Probe resets it.
type probe struct {
	t     *tx
	id    types.TableID
	view  *Table
	taken []bool
}

// Probe returns the transaction's probe, set to table id.
func (t *tx) Probe(id types.TableID, v types.ReadView) (types.WriteProbe, error) {
	view, err := t.table(id, v)
	if err != nil {
		return nil, err
	}
	t.probe = probe{t: t, id: id, view: view, taken: t.probe.taken[:0]}
	return &t.probe, nil
}

func (p *probe) Detached() bool { return p.view != nil && p.view.State.Detached }

func (p *probe) Taken(self types.KeyImage, keys []types.UniqueKey) ([]bool, error) {
	p.taken = p.taken[:0]
	latest := p.t.s.Snapshot().Table(p.id)
	for _, k := range keys {
		p.taken = append(p.taken, p.holds(k, self, latest))
	}
	return p.taken, nil
}

func (p *probe) holds(k types.UniqueKey, self types.KeyImage, latest *Table) bool {
	if k.Identity {
		if bytes.Equal(k.Image, self) {
			return false
		}
		return (p.view != nil && p.view.Holds(k.Image)) || p.t.newest(p.id, k.Image) != nil
	}
	if p.view != nil {
		if _, ok := p.view.IndexHas(k.Index, k.Image, self); ok {
			return true
		}
	}
	if latest != nil {
		if pk, ok := latest.IndexHas(k.Index, k.Image, self); ok {
			return p.t.newest(p.id, pk) != nil
		}
	}
	return false
}

func (p *probe) Gone(keys []types.SourceKey) ([]bool, error) {
	out := make([]bool, len(keys))
	for i, k := range keys {
		if p.view != nil {
			_, out[i] = p.view.IsTouched(k)
		}
		out[i] = out[i] || p.t.hides(p.id, k)
	}
	return out, nil
}

func (p *probe) Row(img types.KeyImage) (*types.StoredRow, error) {
	if r := p.t.newest(p.id, img); r != nil {
		return r, nil
	}
	if p.view != nil {
		if r, ok := p.view.Get(img); ok {
			return r, nil
		}
	}
	return nil, nil
}
