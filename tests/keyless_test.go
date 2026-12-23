// Package core_test — tests/keyless_test.go
//
// Tables without a usable key (a nullable UNIQUE column does not count as
// one): a Source row is identified by its whole content and the Delta counts
// how many identical rows are gone (D-10). Index lookups and reads by column
// values must drop those rows as scans do.
package core_test

import (
	"io"
	"testing"

	core "github.com/virtual-db/vdb-core"
)

// keylessSource serves one table (u, n) with a nullable UNIQUE index on u and
// a plain index on n. It returns at most one row per Next, so a count of
// dropped rows has to hold across batches.
type keylessSource struct{ rows []core.Row }

func (k *keylessSource) Reserve(core.SessionInfo, core.StmtContext) (core.SourceSnapshot, error) {
	return k, nil
}
func (k *keylessSource) Start() error { return nil }
func (k *keylessSource) Close() error { return nil }

func (k *keylessSource) match(col int, v string, want core.ColumnSet, ki uint32, sr *core.SourceRows) {
	for _, r := range k.rows {
		if col >= 0 && (r[col].Null || string(r[col].B) != v) {
			continue
		}
		sr.Rows = append(sr.Rows, core.Project(r, want))
		sr.Keys = append(sr.Keys, core.EncodeSourceKey(r))
		sr.KeyIdx = append(sr.KeyIdx, ki)
	}
}

func (k *keylessSource) Scan(req core.SourceScan) (core.SourceCursor, error) {
	var sr core.SourceRows
	k.match(-1, "", req.Columns, 0, &sr)
	return &oneRow{fakeCursor{sr: sr}}, nil
}

func (k *keylessSource) Lookup(_ core.TableID, idx core.IndexID, keys []core.Key, cols core.ColumnSet) (core.SourceCursor, error) {
	var sr core.SourceRows
	for i, key := range keys {
		k.match(int(idx), string(core.DecodeSourceKey(core.SourceKey(key.Raw))[0].B), cols, uint32(i), &sr)
	}
	return &oneRow{fakeCursor{sr: sr}}, nil
}

func (k *keylessSource) ByColumns(_ core.TableID, cols core.ColumnSet, values []core.Row, want core.ColumnSet) (core.SourceCursor, error) {
	var sr core.SourceRows
	k.match(int(cols[0]), string(values[0][0].B), want, 0, &sr)
	return &oneRow{fakeCursor{sr: sr}}, nil
}

func (k *keylessSource) Exists(_ core.TableID, keys []core.SourceKey) ([]bool, error) {
	out := make([]bool, len(keys))
	for i := range out {
		out[i] = true
	}
	return out, nil
}
func (k *keylessSource) Count(core.TableID) (uint64, error) { return uint64(len(k.rows)), nil }

type oneRow struct{ fakeCursor }

func (c *oneRow) Next(int) (core.SourceRows, error) { return c.fakeCursor.Next(1) }

func lkey(v string) core.Key {
	return core.Key{Image: core.KeyImage(v), Raw: core.EncodeSourceKey([]core.Value{{B: []byte(v)}})}
}

func un(u, n string) core.Row { return core.Row{{B: []byte(u), Null: u == ""}, {B: []byte(n)}} }

func whole(r core.Row) core.RowRef {
	return core.RowRef{Origin: core.OriginSource, SourceKey: core.EncodeSourceKey(r), Whole: r}
}

func TestKeylessLookupsDropDeletedRows(t *testing.T) {
	app := core.New(core.Config{})
	app.UseDriver(&sourceServer{src: &keylessSource{rows: []core.Row{un("a", "1"), un("b", "1"), un("", "2"), un("", "2"), un("", "2")}}})
	api := app.DriverAPI()
	err := api.Catalog().Load([]core.TableDef{{Namespace: []string{"shop"}, Name: "k", Kind: core.Mirrored,
		Columns: []core.ColumnDef{{Name: "u", Nullable: true}, {Name: "n"}},
		Indexes: []core.IndexDef{{ID: 0, Name: "u", Unique: true, Columns: []uint16{0}, OrderProven: true, EqualityProven: true},
			{ID: 1, Name: "n", Columns: []uint16{1}, OrderProven: true, EqualityProven: true}},
		Identity: core.WholeRow, Source: &core.SourceMapping{Namespace: []string{"shop"}, Table: "k"}}}, nil)
	if err != nil {
		t.Fatal(err)
	}
	d, _ := api.Catalog().TableByName([]string{"shop"}, "k")
	s, _ := api.OpenSession(core.SessionInfo{ConnID: 1})
	stmt(t, s, core.PerTransaction)
	lookup := func(idx core.IndexID, vals ...string) (out []string) {
		t.Helper()
		var keys []core.Key
		for _, v := range vals {
			keys = append(keys, lkey(v))
		}
		return twoCols(t)(s.Lookup(d.ID, idx, keys, nil, nil))
	}
	byColumns := func(col uint16, v string) []string {
		t.Helper()
		return twoCols(t)(s.ByColumns(d.ID, core.IndexID(col), core.KeyImage(v), core.ColumnSet{col}, core.Row{{B: []byte(v)}}, nil, nil))
	}

	equal(t, lookup(0, "a"), "a:1")
	equal(t, lookup(1, "2"), ":2", ":2", ":2")

	// One row deleted: gone from the unique index, the plain index and by value.
	if err := s.Delete(d.ID, whole(un("a", "1"))); err != nil {
		t.Fatal(err)
	}
	equal(t, lookup(0, "a"))
	equal(t, lookup(0, "a", "b"), "b:1")
	equal(t, lookup(1, "1"), "b:1")
	equal(t, byColumns(0, "a"))
	equal(t, byColumns(1, "1"), "b:1")

	// Two of three identical rows deleted: one is left, each time it is asked.
	for i := 0; i < 2; i++ {
		if err := s.Delete(d.ID, whole(un("", "2"))); err != nil {
			t.Fatal(err)
		}
	}
	equal(t, lookup(1, "2"), ":2")
	equal(t, lookup(1, "2"), ":2")
	equal(t, byColumns(1, "2"), ":2")

	// An updated row is found by its new value only.
	if err := s.Update(d.ID, whole(un("b", "1")), un("c", "1"), []core.KeyImage{core.KeyImage("c"), core.KeyImage("1")}); err != nil {
		t.Fatal(err)
	}
	equal(t, lookup(0, "b"))
	equal(t, lookup(0, "c"), "c:1")
	equal(t, lookup(1, "1"), "c:1")
	equal(t, byColumns(0, "b"))
}

func twoCols(t *testing.T) func(core.Cursor, error) []string {
	return func(c core.Cursor, err error) []string {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
		defer c.Close()
		var out []string
		for {
			b, err := c.Next(100, 0)
			for _, r := range b.Rows {
				out = append(out, string(r[0].B)+":"+string(r[1].B))
			}
			if err == io.EOF {
				return out
			}
			if err != nil {
				t.Fatal(err)
			}
		}
	}
}
