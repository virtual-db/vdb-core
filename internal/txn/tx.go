// Package txn implements transactions (implementation plan doc 04 §2): the
// snapshot pair, each transaction's writes, statement and named savepoints, DDL
// staged with the transaction, and commit.
package txn

// Package txn — tx.go

import (
	"bytes"
	"slices"
	"strings"

	"github.com/virtual-db/vdb-core/types"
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

	held       []func()    // the statement's row events, raised when it ends
	sent       []types.Row // the rows a write pipeline was given, while plug-ins can change them
	stmt       *savepoint
	savepoints []savepoint
	ddl        []types.CatalogChange

	Killed    <-chan struct{}
	published bool // the changes are visible to others: too late to roll back
	told      bool // the event of the running end pipeline was raised
	done      bool
}

// Manager returns the transaction's manager.
func (tx *Tx) Manager() *Manager { return tx.m }

// Hold keeps raise, an event telling of rows the running statement wrote,
// until the statement has succeeded: a statement rollback drops it. Outside a
// statement it raises at once.
func (tx *Tx) Hold(raise func()) {
	if tx.stmt == nil || tx.done {
		raise()
		return
	}
	tx.held = append(tx.held, raise)
}

func (tx *Tx) release() {
	held := tx.held
	tx.held = nil
	for _, raise := range held {
		raise()
	}
}

// Sending notes the rows a write pipeline is about to be given; nil ends it.
func (tx *Tx) Sending(rows []types.Row) { tx.sent = rows }

// KeysUnchanged refuses a write whose rows differ, in a column of any index,
// from those the engine sent: the engine has already taken locks, checked
// foreign keys and computed the key images for the values it sent.
func (tx *Tx) KeysUnchanged(t types.TableID, rows []types.Row) error {
	if tx.sent == nil {
		return nil
	}
	refuse := func(msg string) error { return &types.Error{Code: types.ErrRefused, Table: t, Msg: msg} }
	if len(rows) != len(tx.sent) {
		return refuse("a plug-in may not add or remove rows of a write")
	}
	d, ok := tx.Def(t)
	if !ok {
		return nil
	}
	for i := range rows {
		for _, ix := range d.Indexes {
			for _, c := range ix.Columns {
				var was, is types.Value
				if int(c) < len(tx.sent[i]) {
					was = tx.sent[i][c]
				}
				if int(c) < len(rows[i]) {
					is = rows[i][c]
				}
				if was.Null != is.Null || !was.Null && !bytes.Equal(was.B, is.B) {
					return refuse("a plug-in may not change a column of key '" + ix.Name + "'")
				}
			}
		}
	}
	return nil
}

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
	tx.release()
	if tx.Ctx.Snapshot == types.PerStatement {
		tx.dropPair()
	}
}

// StmtRollback undoes the statement. Whether the statement's locks go too is
// the engine's rule.
func (tx *Tx) StmtRollback() error {
	if tx.stmt == nil {
		return nil
	}
	sp := *tx.stmt
	if err := tx.restore(sp); err != nil {
		return err
	}
	tx.stmt = nil
	tx.held = nil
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

// RollbackTo undoes to a named savepoint, drops later ones, then runs the
// vdb.transaction.rollback pipeline.
func (tx *Tx) RollbackTo(name string) error {
	if err := tx.undoTo(name); err != nil {
		return err
	}
	return tx.m.runRollback(tx, name)
}

func (tx *Tx) undoTo(name string) error {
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

// RowChanged and SourceRowChanged report a change committed after the
// snapshot; false when the storage cannot tell.
func (tx *Tx) RowChanged(t types.TableID, img types.KeyImage) bool {
	c, ok := tx.st.(types.SnapshotChanges)
	return ok && c.RowChanged(t, img)
}

func (tx *Tx) SourceRowChanged(t types.TableID, key types.SourceKey) bool {
	c, ok := tx.st.(types.SnapshotChanges)
	return ok && c.SourceRowChanged(t, key)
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

// Wrote reports whether the transaction changed anything.
func (tx *Tx) Wrote() bool { return len(tx.writes) > 0 || len(tx.ddl) > 0 }

// Done reports whether the transaction has ended.
func (tx *Tx) Done() bool { return tx.done }

// Abort rolls the transaction back through the vdb.transaction.rollback
// pipeline, whose apply handler calls Rollback. A handler cannot keep it from
// rolling back; its error is returned.
func (tx *Tx) Abort() error {
	if tx.done {
		return nil
	}
	return tx.m.runRollback(tx, "")
}

// Rollback discards the writes, tells the engine and closes the Source
// snapshot. It runs no pipeline and raises no event.
func (tx *Tx) Rollback() {
	if tx.done {
		return
	}
	tx.done = true
	tx.held = nil
	tx.st.End()
	tx.m.ended(tx.ID)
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

// Named returns a table by name, as Catalog.TableByName does, seeing also the
// tables this transaction created and not those it dropped.
func (tx *Tx) Named(ns []string, name string) (types.TableDef, bool) {
	for _, c := range tx.ddl {
		if c.Kind == types.CreateTable && strings.EqualFold(c.Table.Name, name) &&
			slices.EqualFunc(c.Table.Namespace, ns, strings.EqualFold) {
			if d, ok := tx.Def(c.Table.ID); ok {
				return d, true
			}
		}
	}
	if d, ok := tx.m.catalog.TableByName(ns, name); ok {
		return tx.Def(d.ID)
	}
	return types.TableDef{}, false
}
