package delta

import (
	"bytes"

	"github.com/virtual-db/vdb-core/internal/types"
)

// lockingView is the view of a locking read when a commit changed the table
// after the snapshot. A locking read sees the newest committed rows, not the
// snapshot (InnoDB): the rows the snapshot holds are read again after their
// lock, and this view adds the ones it does not hold at all. view is nil when
// the snapshot has nothing stored for the table.
type lockingView struct{ view, newer *Table }

var _ types.StoredTable = (*lockingView)(nil)

// fresh reports whether a row of the newer table is one the read must add:
// the view does not hold its image, and no other path yields it. A row whose
// Source key the view never touched is found through that Source row
// (NewestFor); one whose Source key the view touched was dropped from the
// Source, so it is added here.
func (l *lockingView) fresh(r *types.StoredRow) bool {
	if l.view == nil {
		return r.SourceKey == nil
	}
	if l.view.Holds(r.Image) {
		return false
	}
	if r.SourceKey == nil {
		return true
	}
	_, touched := l.view.IsTouched(r.SourceKey)
	return touched
}

func (l *lockingView) Detached() bool { return l.view != nil && l.view.State.Detached }

func (l *lockingView) Size() (int, int, error) {
	if l.view == nil {
		return 0, 0, nil
	}
	return l.view.Size()
}

func (l *lockingView) Hidden(keys []types.SourceKey, images []types.KeyImage) ([]types.Verdict, error) {
	if l.view == nil {
		return make([]types.Verdict, len(keys)), nil
	}
	return l.view.Hidden(keys, images)
}

func (l *lockingView) Find(keys []types.Key) ([]types.Found, error) {
	out := make([]types.Found, len(keys))
	if l.view != nil {
		out, _ = l.view.Find(keys)
	}
	for i := range keys {
		if out[i].Row == nil && !out[i].Hidden {
			if r, ok := l.newer.Get(keys[i].Image); ok && l.fresh(r) {
				out[i].Row = r
			}
		}
	}
	return out, nil
}

func (l *lockingView) HiddenKeys() ([]types.TouchedInfo, error) {
	if l.view == nil {
		return nil, nil
	}
	return l.view.HiddenKeys()
}

func (l *lockingView) ShadowImages() ([]types.KeyImage, error) {
	if l.view == nil {
		return nil, nil
	}
	return l.view.ShadowImages()
}

func (l *lockingView) ByIdentity(r types.ImageRange, dir types.Direction) (types.RowIter, error) {
	m := &mergeIter{l: l, b: l.newer.RowsInRange(r, dir), backward: dir == types.Backward,
		image: func(r *types.StoredRow) types.KeyImage { return r.Image }}
	if l.view != nil {
		m.a = l.view.RowsInRange(r, dir)
	}
	return m, nil
}

func (l *lockingView) ByIndex(id types.IndexID, r types.ImageRange, dir types.Direction) (types.RowIter, error) {
	m := &mergeIter{l: l, b: l.newer.IndexInRange(id, r, dir), backward: dir == types.Backward,
		image: func(r *types.StoredRow) types.KeyImage { return r.Images[id] }}
	if l.view != nil {
		m.a = l.view.IndexInRange(id, r, dir)
	}
	return m, nil
}

// mergeIter merges the view's rows with the fresh ones of the newer table, in
// order of index image, then identity image.
type mergeIter struct {
	l        *lockingView
	a, b     *Iter // a is nil when the view is
	ra, rb   *types.StoredRow
	image    func(*types.StoredRow) types.KeyImage
	backward bool
	started  bool
}

func (m *mergeIter) nextA() {
	m.ra = nil
	if m.a != nil {
		m.ra, _ = m.a.Next()
	}
}

func (m *mergeIter) nextB() {
	for {
		if m.rb, _ = m.b.Next(); m.rb == nil || m.l.fresh(m.rb) {
			return
		}
	}
}

func (m *mergeIter) Next() (*types.StoredRow, error) {
	if !m.started {
		m.started = true
		m.nextA()
		m.nextB()
	}
	takeA := m.rb == nil
	if !takeA && m.ra != nil {
		c := bytes.Compare(m.image(m.ra), m.image(m.rb))
		if c == 0 {
			c = bytes.Compare(m.ra.Image, m.rb.Image)
		}
		takeA = (c <= 0) != m.backward || c == 0
	}
	if takeA {
		r := m.ra
		m.nextA()
		return r, nil
	}
	r := m.rb
	m.nextB()
	return r, nil
}

func (m *mergeIter) Close() {
	if m.a != nil {
		m.a.Close()
	}
	m.b.Close()
}
