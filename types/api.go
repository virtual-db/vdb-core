// Package types — api.go
//
// The engine-facing interfaces: DriverAPI, Session, ScanHandle and Catalog
// (implementation plan doc 03 §4, doc 06 §1.2). The root package re-exports
// them; they are declared here so internal/driverapi can return them.
package types

// DriverAPI is the engine's only door into the core.
type DriverAPI interface {
	// Sessions: one per client connection that touches a VDB table.
	OpenSession(info SessionInfo) (Session, error)
	// Kill marks the connection's session killed and closes the channel
	// Session.Transaction returned, which ends the engine's waits.
	Kill(connID uint64)

	// Catalog of record.
	Catalog() Catalog
	// OnTransactionEnd installs the engine's one hook on the end of every
	// transaction, by commit or rollback, whoever ended it. It runs after a
	// commit's changes became visible and before the Source snapshot closes:
	// where the engine drops the transaction's locks. Called before Run.
	OnTransactionEnd(fn func(tx uint64))
	// Reserve asks the memory limit for room for n more bytes the engine
	// keeps for its clients. kind names them ("lock") in vdb.limit.reached.
	Reserve(n int, kind string) error
	// ReserveFor is Reserve for a connection, which vdb.limit.reached names.
	ReserveFor(conn uint64, n int, kind string) error

	// Client connections and statements, as the engine observes them.
	ConnectionOpened(connID uint64, account, addr string) error
	ConnectionClosed(connID uint64, account, addr string)
	QueryReceived(connID uint64, query, database string) (string, error)
	QueryCompleted(connID uint64, q QueryInfo)

	// Status for the vdb schema and metrics.
	DeltaStats() DeltaStats
	MemoryStats() MemoryStats
	// Delta returns a stable read of the committed Delta (vdb.delta_sql).
	Delta() DeltaReader
	// Transforms lists columns plugins transform, as "database.table.column".
	Transforms() []string
	// Emit publishes an engine event (vdb.source.requested and the others).
	Emit(event string, payload any)
	// HasHandlers reports whether anything besides the built-in handlers is
	// attached to a point.
	HasHandlers(point string) bool
}

// Session is one client connection's view of the core. Used by one goroutine
// at a time, except that Kill may come from any goroutine.
type Session interface {
	StmtBegin(ctx StmtContext) error
	StmtEnd() error
	StmtRollback() error
	Snapshot() error
	Commit() error
	Rollback() error
	Savepoint(name string) error
	RollbackTo(name string) error
	Release(name string) error
	// Transaction returns the open transaction's id, opening one when none is
	// open, and a channel that closes when the session is killed. A larger id
	// is a younger transaction; no id is 0 or used twice.
	Transaction() (id uint64, killed <-chan struct{}, err error)
	// TxID returns the open transaction's id, or 0.
	TxID() uint64

	Scan(req ScanRequest) (ScanHandle, error)
	// Lookup answers keys on index idx as a cursor (see LookupCursor).
	Lookup(t TableID, idx IndexID, keys []Key, cols ColumnSet, locks *ReadLocks) (LookupCursor, error)
	// ByColumns reads every merged row whose columns cols equal values: the
	// Delta through index idx at image img (a key prefix), the Source by value.
	// The rows come as a cursor, so the caller can stop early (RESTRICT).
	ByColumns(t TableID, idx IndexID, img KeyImage, cols ColumnSet, values Row, want ColumnSet, locks *ReadLocks) (Cursor, error)
	Count(t TableID) (count uint64, declined bool, err error)

	Insert(t TableID, rows []Row, images [][]KeyImage) ([]WriteResult, error)
	Update(t TableID, old RowRef, row Row, images []KeyImage) error
	Delete(t TableID, old RowRef) error
	Truncate(t TableID) error
	// DeleteAll is a DELETE without WHERE (SD-1): the table is detached like
	// TRUNCATE, but as a Delta change that statement and transaction rollback
	// undo, with no catalog change, so the engine keeps AUTO_INCREMENT. It
	// returns the rows deleted, the table's exact row count. declined means
	// the count was declined (too many shadowed keys): nothing was changed
	// and the engine deletes row by row.
	DeleteAll(t TableID) (deleted uint64, declined bool, err error)

	// TableByName is the catalog's, plus the tables this transaction has
	// created and not yet committed (CREATE TABLE ... SELECT fills one).
	TableByName(namespace []string, name string) (TableDef, bool)

	// DDL, staged in the transaction so it commits with the engine's own DDL.
	ApplyDDL(c CatalogChange) (TableID, error)
	ApplySourceDDL(c CatalogChange) (TableID, error)
	AlterRows(t TableID) Cursor
	AlterPut(t TableID, rows []Row, images [][]KeyImage) error

	// Info returns the session's identity; InTransaction whether one is open.
	Info() SessionInfo
	InTransaction() bool

	End() error
}

// ScanHandle is one ScanOpen: one cursor for unordered scans, two for ordered ones.
type ScanHandle interface {
	Source() Cursor
	Delta() Cursor
	Merged() Cursor
	ShadowImages() []KeyImage
	Close() error
}

// Catalog is the catalog of record as the engine sees it.
type Catalog interface {
	Tables() []TableDef
	Table(id TableID) (TableDef, bool)
	TableByName(namespace []string, name string) (TableDef, bool)
	Objects() []Object

	Load(defs []TableDef, objs []Object) error
	ApplySource(change SourceChange) (TableID, error)
	Provide(id TableID, p RowProvider)
	RecordObject(obj Object) error
}

// DeltaRow is one committed Delta row as DeltaReader yields it.
type DeltaRowInfo struct {
	Table     TableID
	Image     KeyImage
	Row       Row
	Origin    Origin
	SourceKey SourceKey
}

// TouchedInfo is one committed touched key.
type TouchedInfo struct {
	Table TableID
	Key   SourceKey
	Count uint32
}

// DeltaReader reads one stable snapshot of the committed Delta.
type DeltaReader interface {
	Tables() []TableID
	Rows(t TableID, fn func(DeltaRowInfo) bool)
	Touched(t TableID, fn func(TouchedInfo) bool)
}
