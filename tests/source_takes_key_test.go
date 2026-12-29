package core_test

import (
	"testing"

	core "github.com/virtual-db/vdb-core"
)

// A Source row added under a key VDB already holds stays hidden (vdb-core#36):
// VDB's row is the only one scans and counts see.
func TestSourceTakesAKeyVDBHolds(t *testing.T) {
	e := newEnv(t)
	s := e.session(1)
	stmt(t, s, core.PerTransaction)
	if _, err := s.Insert(e.users, []core.Row{row(4, "dan"), row(6, "gone")}, [][]core.KeyImage{images(4), images(6)}); err != nil {
		t.Fatal(err)
	}
	// Row 2 moves to key 5.
	if err := s.Update(e.users, srcRef(2), row(5, "bob"), images(5)); err != nil {
		t.Fatal(err)
	}
	if err := s.Commit(); err != nil {
		t.Fatal(err)
	}
	for _, id := range []int{4, 5} {
		e.src.tables[e.users].rows[id] = row(id, "source")
	}

	check := func(conn uint64, count uint64, want ...string) {
		t.Helper()
		r := e.session(conn)
		stmt(t, r, core.PerTransaction)
		equal(t, scanAll(t, r, e.users), want...)
		n, declined, err := r.Count(e.users)
		if err != nil || declined || n != count {
			t.Fatalf("count = %d %v %v, want %d", n, declined, err, count)
		}
		if err := r.Commit(); err != nil {
			t.Fatal(err)
		}
	}
	check(2, 5, "1:ann", "3:cid", "4:dan", "5:bob", "6:gone")

	// Updating a held row keeps the key hidden; deleting VDB's row lets the
	// Source's row under that key show.
	stmt(t, s, core.PerTransaction)
	ref := core.RowRef{Origin: core.OriginDelta, PK: core.Key{Image: img(4)}}
	if err := s.Update(e.users, ref, row(4, "danny"), images(4)); err != nil {
		t.Fatal(err)
	}
	if err := s.Delete(e.users, core.RowRef{Origin: core.OriginDelta, PK: core.Key{Image: img(6)}}); err != nil {
		t.Fatal(err)
	}
	if err := s.Commit(); err != nil {
		t.Fatal(err)
	}
	e.src.tables[e.users].rows[6] = row(6, "source")
	check(3, 5, "1:ann", "3:cid", "4:danny", "5:bob", "6:source")
}
