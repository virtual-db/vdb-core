// Package changelog turns a transaction's writes into a
// change set and back (implementation plan doc 06 §2). Change sets carry
// commit sequence numbers; persistence subscribes to them through ordinary
// pipeline handlers (sync) or event subscribers (async), and restores them at
// start through vdb.server.start.configure.
package changelog

import (
	"bytes"
	"sync/atomic"

	"github.com/virtual-db/vdb-core/internal/types"
)

// FormatVersion is the change set's JSON format version (D-77).
const FormatVersion = 1

// Sequence hands out commit sequence numbers. Safe for concurrent use.
type Sequence struct{ n atomic.Uint64 }

// Next returns the next sequence number.
func (s *Sequence) Next() uint64 { return s.n.Add(1) }

// Current returns the last sequence number handed out.
func (s *Sequence) Current() uint64 { return s.n.Load() }

// Advance moves the counter to at least seq (restore).
func (s *Sequence) Advance(seq uint64) {
	for {
		cur := s.n.Load()
		if cur >= seq || s.n.CompareAndSwap(cur, seq) {
			return
		}
	}
}

// FromWrites builds a change set from writes, in the order they were made.
func FromWrites(seq uint64, kind types.ChangeKind, ws []*types.Write) *types.ChangeSet {
	cs := &types.ChangeSet{V: FormatVersion, Seq: seq, Kind: kind}
	hide := func(w *types.Write, n int32) {
		cs.Touched = append(cs.Touched, types.TouchChange{Table: w.Table, Key: w.Old.SourceKey, Image: w.Old.PK.Image, Delta: n, Whole: w.Keyless})
	}
	put := func(t types.TableID, r *types.StoredRow) {
		cs.Rows = append(cs.Rows, types.RowChange{Table: t, Op: types.RowPut, Image: r.Image,
			Origin: r.Origin, SourceKey: r.SourceKey, Row: r.Row, Images: r.Images, HeldKey: r.HeldKey})
	}
	for _, w := range ws {
		switch w.Kind {
		case types.WritePut, types.WriteRemove:
			if w.Old != nil {
				if w.Old.Origin == types.OriginSource {
					hide(w, 1)
				} else if w.Row == nil || !bytes.Equal(w.Old.PK.Image, w.Row.Image) {
					cs.Rows = append(cs.Rows, types.RowChange{Table: w.Table, Op: types.RowDelete, Image: w.Old.PK.Image})
				}
			}
			if w.Row != nil {
				put(w.Table, w.Row)
			}
		case types.WriteHide:
			hide(w, w.Count)
		case types.WriteTruncate:
			cs.Rows = dropTable(cs.Rows, w.Table)
			cs.Touched = dropTouches(cs.Touched, w.Table)
			cs.Truncate = append(cs.Truncate, w.Table)
		case types.WriteReplaceAll:
			cs.Rows = dropTable(cs.Rows, w.Table)
			cs.Replaced = append(cs.Replaced, w.Table)
			for _, r := range w.Rows {
				put(w.Table, r)
			}
		}
	}
	return cs
}

func dropTable(rs []types.RowChange, t types.TableID) []types.RowChange {
	out := rs[:0]
	for _, r := range rs {
		if r.Table != t {
			out = append(out, r)
		}
	}
	return out
}

func dropTouches(ts []types.TouchChange, t types.TableID) []types.TouchChange {
	out := ts[:0]
	for _, x := range ts {
		if x.Table != t {
			out = append(out, x)
		}
	}
	return out
}

// ToWrites turns a change set's row, touch and truncate changes back into
// writes for replay. Catalog changes are replayed by the catalog.
func ToWrites(cs *types.ChangeSet) []*types.Write {
	var ws []*types.Write
	for _, t := range cs.Truncate {
		ws = append(ws, &types.Write{Kind: types.WriteTruncate, Table: t})
	}
	for _, t := range cs.Replaced {
		ws = append(ws, &types.Write{Kind: types.WriteReplaceAll, Table: t})
	}
	for _, tc := range cs.Touched {
		ws = append(ws, &types.Write{Kind: types.WriteHide, Table: tc.Table, Count: tc.Delta, Keyless: tc.Whole,
			Old: &types.RowRef{Origin: types.OriginSource, SourceKey: tc.Key, PK: types.Key{Image: tc.Image}}})
	}
	for _, rc := range cs.Rows {
		if rc.Op == types.RowDelete {
			ws = append(ws, &types.Write{Kind: types.WriteRemove, Table: rc.Table,
				Old: &types.RowRef{Origin: types.OriginDelta, PK: types.Key{Image: rc.Image}}})
			continue
		}
		ws = append(ws, &types.Write{Kind: types.WritePut, Table: rc.Table, Row: &types.StoredRow{
			Image: rc.Image, Row: rc.Row, Origin: rc.Origin, SourceKey: rc.SourceKey, Images: rc.Images,
			HeldKey: rc.HeldKey}})
	}
	return ws
}
