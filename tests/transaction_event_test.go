package core_test

import (
	"errors"
	"sync/atomic"
	"testing"

	core "github.com/virtual-db/vdb-core"
	"github.com/virtual-db/vdb-core/internal/payloads"
)

// A transaction that wrote raises committed or rolledback, whichever
// happened, once, and only after it happened, wherever a handler fails.
func TestTransactionEventTellsWhatHappened(t *testing.T) {
	const commit, rollback = "vdb.transaction.commit.", "vdb.transaction.rollback."
	var e *eventEnv
	var id atomic.Int64 // the row the case inserts
	id.Store(100)
	visible := func() bool {
		found := false
		e.api.Delta().Rows(e.users, func(r core.DeltaRowInfo) bool {
			found = found || string(r.Image) == string(img(int(id.Load())))
			return true
		})
		return found
	}
	e = newEventEnv(t, func(event string, p any) string {
		if pl, ok := p.(payloads.TransactionRollbackPayload); ok && pl.Savepoint != "" {
			return "rolledback to " + pl.Savepoint
		}
		if event == "vdb.transaction.committed" {
			if !visible() {
				return "committed before the row was visible"
			}
			return "committed"
		}
		return "rolledback"
	}, "vdb.transaction.committed", "vdb.transaction.rolledback")

	ended := false
	e.api.OnTransactionEnd(func(uint64) { ended = true })
	fail := map[string]bool{} // point and priority that fail
	attach := func(point string, priority int, name string) {
		e.app.Attach(point, priority, func(c, p any) (any, any, error) {
			if point == rollback+"emit" && p.(payloads.TransactionRollbackPayload).Savepoint == "" && !ended {
				t.Errorf("%s ran before the transaction ended", point)
			}
			if fail[name] {
				return c, p, errors.New("refused at " + name)
			}
			return c, p, nil
		})
	}
	for _, pipe := range []string{commit, rollback} {
		for _, point := range []string{"build_context", "apply", "emit"} {
			attach(pipe+point, 5, pipe+point+" before")
			attach(pipe+point, 20, pipe+point+" after")
		}
	}

	e.run()

	conn := uint64(0)
	begin := func() core.Session {
		t.Helper()
		conn++
		n := int(id.Add(1))
		clear(fail)
		ended = false
		s := e.session(conn)
		stmt(t, s, core.PerTransaction)
		if res, err := s.Insert(e.users, []core.Row{row(n, "x")}, [][]core.KeyImage{images(n)}); err != nil || res[0].Err != nil {
			t.Fatal(res, err)
		}
		return s
	}
	for _, c := range []struct {
		fail   []string
		event  string
		failed bool
	}{
		{nil, "committed", false},
		{[]string{commit + "build_context before"}, "rolledback", true},
		{[]string{commit + "apply before"}, "rolledback", true},
		{[]string{commit + "apply after"}, "committed", true},
		{[]string{commit + "emit before"}, "committed", true},
		{[]string{commit + "emit after"}, "committed", true},
		{[]string{commit + "apply before", rollback + "apply before"}, "rolledback", true},
		{[]string{commit + "apply before", rollback + "emit after"}, "rolledback", true},
	} {
		s := begin()
		for _, f := range c.fail {
			fail[f] = true
		}
		if err := s.Commit(); (err != nil) != c.failed {
			t.Errorf("commit with %v failing: %v", c.fail, err)
		}
		if err := s.Rollback(); err != nil { // as mysqld may, after a failed commit
			t.Error(err)
		}
		e.want("commit", c.event)
		if visible() != (c.event == "committed") || !ended {
			t.Errorf("commit with %v failing: row visible %v, ended %v", c.fail, visible(), ended)
		}
	}
	for _, f := range []string{"", "build_context before", "apply before", "apply after", "emit before", "emit after"} {
		s := begin()
		if f != "" {
			fail[rollback+f] = true
		}
		if err := s.Rollback(); (err != nil) != (f != "") {
			t.Errorf("rollback with %q failing: %v", f, err)
		}
		e.want("rollback, failing at "+f, "rolledback")
		if visible() || !ended {
			t.Errorf("rollback with %q failing: row visible %v, ended %v", f, visible(), ended)
		}
		s = begin()
		if f != "" {
			fail[rollback+f] = true
		}
		if err := s.Savepoint("a"); err != nil {
			t.Fatal(err)
		}
		if err := s.RollbackTo("a"); (err != nil) != (f != "") {
			t.Errorf("rollback to a savepoint with %q failing: %v", f, err)
		}
		e.want("rollback to a savepoint, failing at "+f, "rolledback to a")
		clear(fail)
		if s.TxID() == 0 {
			t.Error("rolling back to a savepoint ended the transaction")
		}
		if err := s.Commit(); err != nil {
			t.Error(err)
		}
		e.want("commit after a savepoint", "committed")
	}
}
