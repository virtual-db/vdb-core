package merge

import (
	"bytes"

	"github.com/virtual-db/vdb-core/internal/delta"
	"github.com/virtual-db/vdb-core/internal/txn"
	"github.com/virtual-db/vdb-core/internal/types"
)

// Locking reads see the newest committed rows, not the snapshot (InnoDB). A
// row the snapshot view holds is re-read with tx.Latest after its lock; the
// rows below are the ones the view does not hold at all: committed into the
// Delta by other transactions after the snapshot.

// locking reports whether a read takes row locks.
func locking(lk *types.ReadLocks) bool { return lk != nil && lk.Row != nil }

// newer returns the committed table a locking read also iterates, or nil.
func newer(tx *txn.Tx, t types.TableID, lk *types.ReadLocks) *delta.Table {
	if !locking(lk) {
		return nil
	}
	return tx.Newer(t)
}

// fresh reports whether a row of the newer committed table is one the read
// must add: the view does not hold its image, and no other path yields it. A
// row with a Source key the view never touched comes from the Source path,
// which swaps in the latest committed version (filterSourceIdx); one whose
// Source key the view touched was dropped from the Source, so it is added here.
func fresh(view *delta.Table, r *delta.DeltaRow) bool {
	if view == nil {
		return r.SourceKey == nil
	}
	if view.Holds(r.Image) {
		return false
	}
	if r.SourceKey == nil {
		return true
	}
	_, touched := view.IsTouched(r.SourceKey)
	return touched
}

// rowIter is a Delta row iterator.
type rowIter interface {
	Next() *delta.DeltaRow
	Close()
}

// freshIter yields the fresh rows of an iterator over the newer table.
type freshIter struct {
	it   *delta.Iter
	view *delta.Table
}

func (f *freshIter) Next() *delta.DeltaRow {
	for {
		r := f.it.Next()
		if r == nil || fresh(f.view, r) {
			return r
		}
	}
}

func (f *freshIter) Close() { f.it.Close() }

// mergeIter merges two iterators of one range in index order: the index
// image, then the identity image.
type mergeIter struct {
	a, b     rowIter
	ra, rb   *delta.DeltaRow
	idx      types.IndexID
	identity bool
	forward  bool
	started  bool
}

func (m *mergeIter) cmp(x, y *delta.DeltaRow) int {
	if !m.identity {
		if c := bytes.Compare(indexImage(x, m.idx), indexImage(y, m.idx)); c != 0 {
			return c
		}
	}
	return bytes.Compare(x.Image, y.Image)
}

func (m *mergeIter) Next() *delta.DeltaRow {
	if !m.started {
		m.started = true
		m.ra, m.rb = m.a.Next(), m.b.Next()
	}
	if m.ra == nil && m.rb == nil {
		return nil
	}
	takeA := m.rb == nil
	if !takeA && m.ra != nil {
		c := m.cmp(m.ra, m.rb)
		takeA = (m.forward && c <= 0) || (!m.forward && c >= 0)
	}
	if takeA {
		r := m.ra
		m.ra = m.a.Next()
		return r
	}
	r := m.rb
	m.rb = m.b.Next()
	return r
}

func (m *mergeIter) Close() {
	m.a.Close()
	m.b.Close()
}

// emptyIter yields nothing.
type emptyIter struct{}

func (emptyIter) Next() *delta.DeltaRow { return nil }
func (emptyIter) Close()                {}
