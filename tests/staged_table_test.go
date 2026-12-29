package core_test

import (
	"testing"

	core "github.com/virtual-db/vdb-core"
)

// A transaction sees by name the table it has created and not yet committed;
// no other does.
func TestStagedTableByName(t *testing.T) {
	e := newEnv(t)
	s, other := e.session(1), e.session(2)
	stmt(t, s, core.PerTransaction)
	def := core.TableDef{Namespace: []string{"shop"}, Name: "copy", Kind: core.Local, Columns: []core.ColumnDef{{Name: "id"}}}
	if _, err := s.ApplyDDL(core.CatalogChange{Kind: core.CreateTable, Table: def}); err != nil {
		t.Fatal(err)
	}
	if _, ok := s.TableByName([]string{"SHOP"}, "Copy"); !ok {
		t.Fatal("the creating transaction does not see its table")
	}
	if _, ok := other.TableByName([]string{"shop"}, "copy"); ok {
		t.Fatal("another session sees an uncommitted table")
	}
	if err := s.Commit(); err != nil {
		t.Fatal(err)
	}
	if _, ok := other.TableByName([]string{"shop"}, "copy"); !ok {
		t.Fatal("the committed table is not found")
	}
}
