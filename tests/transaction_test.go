package core_test

import (
	"errors"
	"testing"

	core "github.com/virtual-db/vdb-core"
)

// The engine keeps its locks by transaction id and drops them in the
// OnTransactionEnd hook, so the hook must run once for every transaction,
// however it ends, and only when its changes are visible.
func TestOnTransactionEnd(t *testing.T) {
	refuse := "" // the pipeline that fails next
	app := core.New(core.Config{})
	app.UseDriver(&sourceServer{src: &fakeSource{tables: map[core.TableID]*fakeTable{}}})
	for _, p := range []string{"vdb.transaction.begin", "vdb.transaction.commit"} {
		point := p + ".authorize"
		if p == "vdb.transaction.commit" {
			point = p + ".apply"
		}
		app.Attach(point, 1, func(c, v any) (any, any, error) {
			if refuse == p {
				return c, v, errors.New("refused")
			}
			return c, v, nil
		})
	}
	api := app.DriverAPI()
	if err := api.Catalog().Load([]core.TableDef{{Namespace: []string{"s"}, Name: "l", Kind: core.Local,
		Columns: []core.ColumnDef{{Name: "id"}, {Name: "e1"}, {Name: "e2"}},
		Indexes: []core.IndexDef{{Name: "PRIMARY", Primary: true, Unique: true, Columns: []uint16{0}, OrderProven: true, EqualityProven: true}}}}, nil); err != nil {
		t.Fatal(err)
	}
	d, _ := api.Catalog().TableByName([]string{"s"}, "l")
	var ended []uint64
	rows := 0
	api.OnTransactionEnd(func(tx uint64) {
		ended = append(ended, tx)
		rows = 0
		api.Delta().Rows(d.ID, func(core.DeltaRowInfo) bool { rows++; return true })
	})
	var last uint64
	begin := func(conn uint64) core.Session {
		t.Helper()
		s, err := api.OpenSession(core.SessionInfo{ConnID: conn})
		if err != nil {
			t.Fatal(err)
		}
		if s.TxID() != 0 {
			t.Fatal("a new session has a transaction")
		}
		id, killed, err := s.Transaction() // opens one
		if err != nil || id <= last || id != s.TxID() || killed == nil {
			t.Fatalf("Transaction() = %d, %v, %v; TxID %d, last %d", id, killed, err, s.TxID(), last)
		}
		if again, _, _ := s.Transaction(); again != id {
			t.Fatalf("a second call opened transaction %d", again)
		}
		last = id
		return s
	}
	want := func(what string, n int) {
		t.Helper()
		if len(ended) != 1 || ended[0] != last || rows != n {
			t.Fatalf("%s: ended %v, want [%d]; %d rows visible, want %d", what, ended, last, rows, n)
		}
		ended = nil
	}
	insert := func(s core.Session, id int) {
		t.Helper()
		if res, err := s.Insert(d.ID, []core.Row{arow(id, id, id)}, [][]core.KeyImage{aimg(id, id, id)}); err != nil || res[0].Err != nil {
			t.Fatal(res, err)
		}
	}

	s := begin(1)
	insert(s, 1)
	if err := s.Commit(); err != nil || s.TxID() != 0 {
		t.Fatal(err, s.TxID())
	}
	want("commit", 1)

	s = begin(2)
	_ = s.Commit()
	want("commit without writes", 1)

	s = begin(3)
	insert(s, 3)
	_ = s.Rollback()
	want("rollback", 1)

	s = begin(4)
	insert(s, 4)
	refuse = "vdb.transaction.commit"
	if err := s.Commit(); err == nil {
		t.Fatal("the commit was not refused")
	}
	refuse = ""
	want("refused commit", 1)

	s = begin(5)
	_ = s.End()
	want("end of the session", 1)

	begin(6)
	if _, err := api.OpenSession(core.SessionInfo{ConnID: 6}); err != nil {
		t.Fatal(err)
	}
	want("a new session on the same connection", 1)

	refuse = "vdb.transaction.begin"
	s, _ = api.OpenSession(core.SessionInfo{ConnID: 7})
	if _, _, err := s.Transaction(); err == nil {
		t.Fatal("the transaction was not refused")
	}
	last++
	want("refused begin", 1)
}

// Kill closes the channel of the running statement; the next statement gets a new one.
func TestTransactionKilled(t *testing.T) {
	api := core.New(core.Config{}).DriverAPI()
	s, _ := api.OpenSession(core.SessionInfo{ConnID: 1})
	_, killed, err := s.Transaction()
	if err != nil {
		t.Fatal(err)
	}
	api.Kill(1)
	select {
	case <-killed:
	default:
		t.Fatal("Kill did not close the channel")
	}
	var ce *core.Error
	if _, _, err := s.Transaction(); !errors.As(err, &ce) || ce.Code != core.ErrKilled {
		t.Fatalf("Transaction() after Kill = %v", err)
	}
	if err := s.StmtBegin(core.StmtContext{}); err != nil {
		t.Fatal(err)
	}
	_, killed, err = s.Transaction()
	select {
	case <-killed:
		t.Fatal("the next statement is killed too")
	default:
	}
	if err != nil {
		t.Fatal(err)
	}
}
