// Package txn — manager.go
//
// The transaction manager: the commit lock, commit sequence numbers, and
// commit.
package txn

import (
	"fmt"
	"sync"
	"sync/atomic"

	"github.com/virtual-db/vdb-core/internal/catalog"
	"github.com/virtual-db/vdb-core/internal/changelog"
	"github.com/virtual-db/vdb-core/internal/payloads"
	"github.com/virtual-db/vdb-core/internal/points"
	"github.com/virtual-db/vdb-core/internal/types"
)

// CommitFunc runs the vdb.transaction.commit pipeline for a change set. Its
// apply handler calls Manager.Publish. An error fails the commit.
type CommitFunc func(tx *Tx, cs *types.ChangeSet) error

// RollbackFunc runs the vdb.transaction.rollback pipeline. Its apply handler
// calls Tx.Rollback, except for a savepoint, which is already undone.
type RollbackFunc func(tx *Tx, savepoint string) error

// EmitFunc raises an event.
type EmitFunc func(event string, payload any)

// Manager owns the storage of changed rows, the commit lock and the
// commit sequence. Safe for concurrent use.
type Manager struct {
	store    types.Storage
	source   types.Source
	catalog  *catalog.Catalog
	Seq      *changelog.Sequence
	commitMu sync.RWMutex
	nextTx   atomic.Uint64
	commit   CommitFunc
	rollback RollbackFunc
	emit     EmitFunc
	onEnd    func(tx uint64) // the engine's hook

	mu      sync.Mutex
	pending map[uint64]*Tx // by connection id, while its commit or rollback pipeline runs
}

// New returns a manager.
func New(store types.Storage, cat *catalog.Catalog, seq *changelog.Sequence) *Manager {
	return &Manager{store: store, catalog: cat, Seq: seq,
		pending: map[uint64]*Tx{}}
}

// SetSource installs the engine's Source adapter.
func (m *Manager) SetSource(s types.Source) { m.source = s }

// SetCommit installs the function that runs the commit pipeline.
func (m *Manager) SetCommit(f CommitFunc) { m.commit = f }

// SetRollback installs the function that runs the rollback pipeline.
func (m *Manager) SetRollback(f RollbackFunc) { m.rollback = f }

// SetEmit installs the function that raises an event.
func (m *Manager) SetEmit(f EmitFunc) { m.emit = f }

// SetStorage replaces the storage. Called before the first transaction.
func (m *Manager) SetStorage(s types.Storage) { m.store = s }

// Storage returns the storage of changed rows.
func (m *Manager) Storage() types.Storage { return m.store }

// Catalog returns the catalog.
func (m *Manager) Catalog() *catalog.Catalog { return m.catalog }

// OnEnd installs the engine's hook on the end of a transaction. Called before
// the first transaction.
func (m *Manager) OnEnd(fn func(tx uint64)) { m.onEnd = fn }

func (m *Manager) ended(tx uint64) {
	if m.onEnd != nil {
		m.onEnd(tx)
	}
}

// Begin starts a transaction. No snapshot is taken yet.
func (m *Manager) Begin(info types.SessionInfo, ctx types.StmtContext) *Tx {
	return &Tx{m: m, ID: m.nextTx.Add(1), Info: info, ReadOnly: ctx.ReadOnly, Ctx: ctx, st: m.store.Begin(info)}
}

// Commit commits tx (doc 04 §2.4): take the commit lock, build the change set
// from its writes, run the commit pipeline (whose apply handler publishes),
// release the commit lock, tell the engine, which drops its locks,
// then close the Source snapshot.
//
// The event tells what happened. A commit that was refused or failed before
// its changes were published is rolled back, through the rollback pipeline. A
// handler that fails after that cannot undo the commit: committed is raised,
// and the handler's error returned.
func (tx *Tx) Commit() error {
	if tx.done {
		return nil
	}
	m := tx.m
	// A statement that commits by itself has succeeded this far.
	tx.release()
	if !tx.Wrote() {
		tx.Rollback()
		return nil
	}
	m.commitMu.Lock()
	seq := m.Seq.Next()
	cs := changelog.FromWrites(seq, types.ChangeCommit, tx.writes)
	cs.Catalog = append(cs.Catalog, tx.ddl...)
	m.setPending(tx)
	var err error
	if m.commit != nil {
		err = m.commit(tx, cs)
	} else {
		err = m.Publish(tx, cs)
	}
	m.clearPending(tx)
	m.commitMu.Unlock()
	if err != nil {
		err = fmt.Errorf("txn.commit: %w", err)
		if !tx.published {
			_ = tx.Abort() // the commit's own error is the one to report
			return err
		}
		if !tx.told {
			m.raise(points.EventTransactionCommitted, payloads.TransactionCommitPayload{ConnectionID: tx.Info.ConnID, Change: cs})
		}
	}
	tx.done = true
	tx.st.End()
	m.ended(tx.ID)
	tx.dropPair()
	return err
}

// runRollback runs the rollback pipeline and makes sure of what it is for:
// when it returns, the transaction is rolled back and the event raised,
// also when a handler failed on the way.
func (m *Manager) runRollback(tx *Tx, savepoint string) error {
	m.setPending(tx)
	var err error
	if m.rollback != nil {
		err = m.rollback(tx, savepoint)
	}
	m.clearPending(tx)
	if savepoint == "" {
		tx.Rollback()
	}
	if !tx.told {
		m.raise(points.EventTransactionRolledback, payloads.TransactionRollbackPayload{ConnectionID: tx.Info.ConnID, Savepoint: savepoint})
	}
	return err
}

func (m *Manager) raise(event string, payload any) {
	if m.emit != nil {
		m.emit(event, payload)
	}
}

// Told notes that the pipeline running for a connection's transaction has
// raised its event.
func (m *Manager) Told(connID uint64) {
	if tx, ok := m.Pending(connID); ok {
		tx.told = true
	}
}

func (m *Manager) setPending(tx *Tx) {
	tx.told = false
	m.mu.Lock()
	m.pending[tx.Info.ConnID] = tx
	m.mu.Unlock()
}

func (m *Manager) clearPending(tx *Tx) {
	m.mu.Lock()
	if m.pending[tx.Info.ConnID] == tx {
		delete(m.pending, tx.Info.ConnID)
	}
	m.mu.Unlock()
}

// Pending returns the transaction that is committing or rolling back on a
// connection, for the apply handlers of those pipelines.
func (m *Manager) Pending(connID uint64) (*Tx, bool) {
	m.mu.Lock()
	defer m.mu.Unlock()
	tx, ok := m.pending[connID]
	return tx, ok
}

// Publish makes a committing transaction's changes visible: the rows first,
// then the catalog. Called with the commit lock held.
func (m *Manager) Publish(tx *Tx, cs *types.ChangeSet) error {
	if err := tx.st.Publish(cs.Seq); err != nil {
		return err
	}
	tx.published = true
	for _, c := range tx.ddl {
		if err := m.catalog.Apply(c); err != nil {
			return err
		}
	}
	return nil
}

// Replay applies a change set outside any transaction (restore at start, and
// captured or Source change sets). Catalog changes are applied to the catalog.
func (m *Manager) Replay(cs *types.ChangeSet) error {
	m.commitMu.Lock()
	defer m.commitMu.Unlock()
	for _, c := range cs.Catalog {
		if c.Kind == types.CreateTable {
			if err := m.catalog.Apply(c); err != nil {
				return err
			}
		}
	}
	ws := []*types.Write{}
	for _, c := range cs.Catalog {
		if c.Kind == types.CreateTable && c.Table.Kind == types.Local {
			ws = append(ws, &types.Write{Kind: types.WriteCreateTable, Table: c.Table.ID, TKind: types.Local, Version: c.Table.Version})
		}
	}
	ws = append(ws, changelog.ToWrites(cs)...)
	for _, c := range cs.Catalog {
		if c.Kind == types.DropTable {
			ws = append(ws, &types.Write{Kind: types.WriteDropTable, Table: c.ID})
		}
	}
	if err := m.store.Restore(ws, cs.Seq); err != nil {
		return err
	}
	for _, c := range cs.Catalog {
		if c.Kind != types.CreateTable {
			if err := m.catalog.Apply(c); err != nil {
				return err
			}
		}
	}
	for _, o := range cs.Objects {
		m.catalog.RestoreObject(o)
	}
	m.Seq.Advance(cs.Seq)
	return nil
}
