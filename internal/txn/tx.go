// Package txn implements transactions (implementation plan doc 04 §2): the
// snapshot pair, each transaction's writes, statement and named savepoints, DDL
// staged with the transaction, and commit.
package txn

// Package txn — tx.go

import (
	"github.com/virtual-db/vdb-core/internal/lock"
	"github.com/virtual-db/vdb-core/internal/types"
)

type savepoint struct {
	name string // empty for the statement savepoint
	mark int    // writes made before it
	ddl  int
}

// Tx is one transaction. Used by one goroutine at a time.
type Tx struct {
	m        *Manager
	ID       uint64
	Info     types.SessionInfo
	ReadOnly bool
	Ctx      types.StmtContext

	st      types.StorageTx
	snapped bool // the storage half of the snapshot pair is taken
	src     types.SourceSnapshot
	srcOpen bool

	writes []*types.Write // in order, for the change set

	stmt       *savepoint
	savepoints []savepoint
	ddl        []types.CatalogChange

	Killed <-chan struct{}
	done   bool
}

// Manager returns the transaction's manager.
func (tx *Tx) Manager() *Manager { return tx.m }

// Begin pushes the statement savepoint and records the statement's context.
func (tx *Tx) Begin(ctx types.StmtContext) {
	tx.Ctx = ctx
	sp := savepoint{mark: len(tx.writes), ddl: len(tx.ddl)}
	tx.stmt = &sp
}

// End pops the statement savepoint. With a per-statement snapshot scope the
// snapshot pair is dropped so the next statement sees the latest committed state.
func (tx *Tx) End() {
	tx.stmt = nil
	if tx.Ctx.Snapshot == types.PerStatement {
		tx.dropPair()
	}
}

// StmtRollback undoes the statement. It releases no lock: whether the
// statement's locks go too is the engine's rule (Locks.ReleaseSince).
func (tx *Tx) StmtRollback() error {
	if tx.stmt == nil {
		return nil
	}
	sp := *tx.stmt
	if err := tx.restore(sp); err != nil {
		return err
	}
	tx.stmt = nil
	return nil
}

func (tx *Tx) restore(sp savepoint) error {
	// A statement rollback may already have undone writes older than sp.
	if sp.mark < len(tx.writes) {
		if err := tx.st.Undo(sp.mark); err != nil {
			return err
		}
		clear(tx.writes[sp.mark:])
		tx.writes = tx.writes[:sp.mark]
	}
	tx.ddl = tx.ddl[:sp.ddl]
	return nil
}

// Savepoint pushes a named savepoint, replacing one of the same name.
func (tx *Tx) Savepoint(name string) {
	tx.Release(name)
	tx.savepoints = append(tx.savepoints, savepoint{name: name, mark: len(tx.writes), ddl: len(tx.ddl)})
}

// RollbackTo undoes to a named savepoint and drops later ones.
func (tx *Tx) RollbackTo(name string) error {
	for i := len(tx.savepoints) - 1; i >= 0; i-- {
		if tx.savepoints[i].name == name {
			if err := tx.restore(tx.savepoints[i]); err != nil {
				return err
			}
			tx.savepoints = tx.savepoints[:i+1]
			return nil
		}
	}
	return types.Errorf(types.ErrRefused, "SAVEPOINT "+name+" does not exist")
}

// Release drops a named savepoint and later ones.
func (tx *Tx) Release(name string) {
	for i := len(tx.savepoints) - 1; i >= 0; i-- {
		if tx.savepoints[i].name == name {
			tx.savepoints = tx.savepoints[:i]
			return
		}
	}
}

// ── snapshot pair ──

// TakePair takes the snapshot pair now (START TRANSACTION WITH CONSISTENT
// SNAPSHOT, or the first read). Under the commit lock's read side, the storage's
// snapshot is taken and the Source snapshot opened before it is released, so no
// commit lands between the two halves (D-35).
func (tx *Tx) TakePair(needSource bool) error {
	if tx.snapped && (!needSource || tx.srcOpen) {
		return nil
	}
	// Reserve the Source connection before the commit lock: waiting for one
	// under the lock's read side would hold every commit behind it.
	var src types.SourceSnapshot
	if needSource && !tx.srcOpen && tx.m.source != nil {
		s, err := tx.m.source.Reserve(tx.Info, tx.Ctx)
		if err != nil {
			return &types.Error{Code: types.ErrSource, Msg: err.Error()}
		}
		src = s
	}
	tx.m.commitMu.RLock()
	defer tx.m.commitMu.RUnlock()
	if !tx.snapped {
		if err := tx.st.Snapshot(); err != nil {
			if src != nil {
				_ = src.Close()
			}
			return err
		}
		tx.snapped = true
	}
	if src != nil {
		if err := src.Start(); err != nil {
			_ = src.Close()
			return &types.Error{Code: types.ErrSource, Msg: err.Error()}
		}
		tx.src, tx.srcOpen = src, true
	}
	return nil
}

func (tx *Tx) dropPair() {
	if tx.snapped {
		tx.st.DropSnapshot()
		tx.snapped = false
	}
	if tx.srcOpen {
		_ = tx.src.Close()
		tx.src, tx.srcOpen = nil, false
	}
}

// Source returns the Source half of the snapshot pair, opening it if needed.
func (tx *Tx) Source() (types.SourceSnapshot, error) {
	if err := tx.TakePair(true); err != nil {
		return nil, err
	}
	if tx.src == nil {
		return nil, types.Errorf(types.ErrSource, "no Source adapter")
	}
	return tx.src, nil
}

// View returns what a read of table t sees, stable across later writes;
// locking says the read takes row locks. Nil means nothing is stored.
func (tx *Tx) View(t types.TableID, locking bool) (types.StoredTable, error) {
	if err := tx.TakePair(false); err != nil {
		return nil, err
	}
	return tx.st.View(t, tx.Ctx.View, locking)
}

// Probe returns the answers a write to table t needs, valid until the next write.
func (tx *Tx) Probe(t types.TableID) (types.WriteProbe, error) {
	if err := tx.TakePair(false); err != nil {
		return nil, err
	}
	return tx.st.Probe(t, tx.Ctx.View)
}

// Newest returns the newest version of a stored row for a locking read: the
// transaction's own, else the last committed, not the snapshot's (product doc
// 05 §3.2). Nil when it is gone.
func (tx *Tx) Newest(t types.TableID, img types.KeyImage) (*types.StoredRow, error) {
	return tx.st.Newest(t, img)
}

// NewestFor reports whether the newest state hides a Source row, and the
// committed row that replaced it.
func (tx *Tx) NewestFor(t types.TableID, key types.SourceKey) (bool, *types.StoredRow, error) {
	return tx.st.NewestFor(t, key)
}

// ── writes ──

// Write stores a write and notes it for the change set.
func (tx *Tx) Write(w *types.Write) error {
	if err := tx.TakePair(false); err != nil {
		return err
	}
	if err := tx.st.Write(w); err != nil {
		return err
	}
	tx.writes = append(tx.writes, w)
	return nil
}

// Stage stages a DDL change, published to the catalog at commit.
func (tx *Tx) Stage(c types.CatalogChange) { tx.ddl = append(tx.ddl, c) }

// Staged returns the staged DDL changes.
func (tx *Tx) Staged() []types.CatalogChange { return tx.ddl }

// Lock takes a lock for this transaction in the lock table.
func (tx *Tx) Lock(r types.Resource, mode types.LockMode, wait types.WaitFunc) error {
	w := lock.Waiter{Tx: tx.ID, Conn: tx.Info.ConnID, Timeout: tx.Ctx.LockWait, Killed: tx.Killed, OnWait: wait}
	return tx.m.locks.Acquire(w, r, mode)
}

// LockNew is Lock that also reports whether a new lock entry was stored
// (lock.Manager.AcquireNew).
func (tx *Tx) LockNew(r types.Resource, mode types.LockMode, wait types.WaitFunc) (bool, error) {
	w := lock.Waiter{Tx: tx.ID, Conn: tx.Info.ConnID, Timeout: tx.Ctx.LockWait, Killed: tx.Killed, OnWait: wait}
	return tx.m.locks.AcquireNew(w, r, mode)
}

// Wrote reports whether the transaction changed anything.
func (tx *Tx) Wrote() bool { return len(tx.writes) > 0 || len(tx.ddl) > 0 }

// Done reports whether the transaction has ended.
func (tx *Tx) Done() bool { return tx.done }

// Rollback discards the writes, releases every lock and closes the Source snapshot.
func (tx *Tx) Rollback() {
	if tx.done {
		return
	}
	tx.done = true
	tx.st.End()
	tx.m.locks.ReleaseAll(tx.ID)
	tx.dropPair()
}

// Def returns a table's definition as this transaction sees it: a change it
// staged (CREATE TABLE ... SELECT inserts into a table not yet committed), else
// the catalog's.
func (tx *Tx) Def(id types.TableID) (types.TableDef, bool) {
	for i := len(tx.ddl) - 1; i >= 0; i-- {
		c := tx.ddl[i]
		switch c.Kind {
		case types.CreateTable, types.AlterTable:
			if c.Table.ID == id {
				return c.Table, true
			}
		case types.DropTable:
			if c.ID == id {
				return types.TableDef{}, false
			}
		}
	}
	return tx.m.catalog.Table(id)
}
