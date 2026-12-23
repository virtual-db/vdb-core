package delta

import "github.com/virtual-db/vdb-core/internal/types"

// Committed returns a stable read of the committed state.
func (s *Store) Committed() types.DeltaReader { return reader{s.Snapshot()} }

type reader struct{ r *Root }

func (d reader) Tables() []types.TableID { return d.r.Tables() }

func (d reader) Rows(t types.TableID, fn func(types.DeltaRowInfo) bool) {
	tb := d.r.Table(t)
	if tb == nil {
		return
	}
	tb.rows.Copy().Scan(func(r *types.StoredRow) bool {
		return fn(types.DeltaRowInfo{Table: t, Image: r.Image, Row: r.Row, Origin: r.Origin, SourceKey: r.SourceKey})
	})
}

func (d reader) Touched(t types.TableID, fn func(types.TouchedInfo) bool) {
	tb := d.r.Table(t)
	if tb == nil {
		return
	}
	tb.touched.Copy().Scan(func(tc *Touched) bool {
		return fn(types.TouchedInfo{Table: t, Key: tc.Key, Count: tc.Count})
	})
}
