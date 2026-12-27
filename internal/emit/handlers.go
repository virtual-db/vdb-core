// Package emit provides the framework's emit-point handlers. These handlers
// fire the corresponding standard vdb.* events via the bus. No mutable state.
package emit

import (
	"fmt"

	"github.com/virtual-db/vdb-core/internal/framework"
	"github.com/virtual-db/vdb-core/internal/payloads"
	"github.com/virtual-db/vdb-core/internal/points"
	"github.com/virtual-db/vdb-core/internal/types"
)

// Handlers fires the standard vdb.* events from pipeline emit points.
// No mutable state.
type Handlers struct {
	// Told, when set, is called with the connection id after a transaction's
	// committed or rolledback event was raised.
	// Hold, when set, keeps a row event until its statement has succeeded.
	Hold func(connID uint64, raise func())
	Told func(connID uint64)
}

// New returns a Handlers ready for registration.
func New() *Handlers {
	return &Handlers{}
}

// rows raises an event about written rows, holding it through Hold when set.
func (h *Handlers) rows(connID uint64, raise func()) {
	if h.Hold != nil {
		h.Hold(connID, raise)
		return
	}
	raise()
}

func (h *Handlers) told(connID uint64) {
	if h.Told != nil {
		h.Told(connID)
	}
}

// Register attaches all emit handlers to r.
// Points covered:
//
//	server.stop.emit             (10) → h.ServerStopped
//	connection.opened.emit       (10) → h.ConnectionOpened
//	connection.closed.emit       (10) → h.ConnectionClosed
//	transaction.begin.emit       (10) → h.TransactionStarted
//	transaction.commit.emit      (10) → h.TransactionCommitted
//	transaction.rollback.emit    (10) → h.TransactionRolledBack
//	write.insert.emit            (10) → h.RecordInserted
//	write.update.emit            (10) → h.RecordUpdated
//	write.delete.emit            (10) → h.RecordDeleted
func (h *Handlers) Register(r framework.Registrar) error {
	for _, reg := range []struct {
		point    string
		priority int
		fn       framework.PointFunc
	}{
		{points.PointServerStopEmit, 10, h.ServerStopped},
		{points.PointConnectionOpenedEmit, 10, h.ConnectionOpened},
		{points.PointConnectionClosedEmit, 10, h.ConnectionClosed},
		{points.PointTransactionBeginEmit, 10, h.TransactionStarted},
		{points.PointTransactionCommitEmit, 10, h.TransactionCommitted},
		{points.PointTransactionRollbackEmit, 10, h.TransactionRolledBack},
		{points.PointWriteInsertEmit, 10, h.RecordInserted},
		{points.PointWriteUpdateEmit, 10, h.RecordUpdated},
		{points.PointWriteDeleteEmit, 10, h.RecordDeleted},
		{points.PointWriteTruncateEmit, 10, h.TableTruncated},
	} {
		if err := r.Attach(reg.point, reg.priority, reg.fn); err != nil {
			return fmt.Errorf("emit: attach %q: %w", reg.point, err)
		}
	}
	return nil
}

// ServerStopped fires vdb.server.stopped from vdb.server.stop.emit.
func (h *Handlers) ServerStopped(ctx any, p any) (any, any, error) {
	hctx := ctx.(framework.HandlerContext)
	hctx.Global.Bus().Emit(points.EventServerStopped, p, hctx)
	return ctx, p, nil
}

// ConnectionOpened fires vdb.connection.opened from vdb.connection.opened.emit.
func (h *Handlers) ConnectionOpened(ctx any, p any) (any, any, error) {
	hctx := ctx.(framework.HandlerContext)
	payload, err := payloads.Decode[payloads.ConnectionOpenedPayload](p)
	if err != nil {
		return ctx, nil, fmt.Errorf("connection.opened.emit: %w", err)
	}
	hctx.Global.Bus().Emit(points.EventConnectionOpened, payload, hctx)
	return ctx, payload, nil
}

// ConnectionClosed fires vdb.connection.closed from vdb.connection.closed.emit.
func (h *Handlers) ConnectionClosed(ctx any, p any) (any, any, error) {
	hctx := ctx.(framework.HandlerContext)
	payload, err := payloads.Decode[payloads.ConnectionClosedPayload](p)
	if err != nil {
		return ctx, nil, fmt.Errorf("connection.closed.emit: %w", err)
	}
	hctx.Global.Bus().Emit(points.EventConnectionClosed, payload, hctx)
	return ctx, payload, nil
}

// TransactionStarted fires vdb.transaction.started from vdb.transaction.begin.emit.
func (h *Handlers) TransactionStarted(ctx any, p any) (any, any, error) {
	hctx := ctx.(framework.HandlerContext)
	payload, err := payloads.Decode[payloads.TransactionBeginPayload](p)
	if err != nil {
		return ctx, nil, fmt.Errorf("transaction.begin.emit: %w", err)
	}
	hctx.Global.Bus().Emit(points.EventTransactionStarted, payload, hctx)
	return ctx, payload, nil
}

// TransactionCommitted fires vdb.transaction.committed from vdb.transaction.commit.emit.
func (h *Handlers) TransactionCommitted(ctx any, p any) (any, any, error) {
	hctx := ctx.(framework.HandlerContext)
	payload, err := payloads.Decode[payloads.TransactionCommitPayload](p)
	if err != nil {
		return ctx, nil, fmt.Errorf("transaction.commit.emit: %w", err)
	}
	hctx.Global.Bus().Emit(points.EventTransactionCommitted, payload, hctx)
	h.told(payload.ConnectionID)
	return ctx, payload, nil
}

// TransactionRolledBack fires vdb.transaction.rolledback from vdb.transaction.rollback.emit.
func (h *Handlers) TransactionRolledBack(ctx any, p any) (any, any, error) {
	hctx := ctx.(framework.HandlerContext)
	payload, err := payloads.Decode[payloads.TransactionRollbackPayload](p)
	if err != nil {
		return ctx, nil, fmt.Errorf("transaction.rollback.emit: %w", err)
	}
	hctx.Global.Bus().Emit(points.EventTransactionRolledback, payload, hctx)
	h.told(payload.ConnectionID)
	return ctx, payload, nil
}

// RecordInserted fires vdb.record.inserted from vdb.write.insert.emit, for the
// rows that were stored. A row that was refused, such as a duplicate key, is
// not in the event, and there is no event when every row was refused. The
// pipeline's payload keeps them all: the engine reads each row's result.
func (h *Handlers) RecordInserted(ctx any, p any) (any, any, error) {
	hctx := ctx.(framework.HandlerContext)
	payload, err := payloads.Decode[payloads.WriteInsertPayload](p)
	if err != nil {
		return ctx, nil, fmt.Errorf("write.insert.emit: %w", err)
	}
	if stored := storedRows(payload); len(stored.Rows) > 0 {
		h.rows(payload.ConnectionID, func() { hctx.Global.Bus().Emit(points.EventRecordInserted, stored, hctx) })
	}
	return ctx, payload, nil
}

// storedRows returns p without the rows its Results refuse. p's own slices
// are not changed.
func storedRows(p payloads.WriteInsertPayload) payloads.WriteInsertPayload {
	refused := func(i int) bool { return i < len(p.Results) && p.Results[i].Err != nil }
	n := 0
	for i := range p.Rows {
		if !refused(i) {
			n++
		}
	}
	if n == len(p.Rows) {
		return p
	}
	out := p
	out.Rows, out.Images, out.Results = make([]types.Row, 0, n), nil, make([]types.WriteResult, 0, n)
	for i, row := range p.Rows {
		if refused(i) {
			continue
		}
		out.Rows = append(out.Rows, row)
		if i < len(p.Images) {
			out.Images = append(out.Images, p.Images[i])
		}
		if i < len(p.Results) {
			out.Results = append(out.Results, p.Results[i])
		}
	}
	return out
}

// RecordUpdated fires vdb.record.updated from vdb.write.update.emit.
func (h *Handlers) RecordUpdated(ctx any, p any) (any, any, error) {
	hctx := ctx.(framework.HandlerContext)
	payload, err := payloads.Decode[payloads.WriteUpdatePayload](p)
	if err != nil {
		return ctx, nil, fmt.Errorf("write.update.emit: %w", err)
	}
	h.rows(payload.ConnectionID, func() { hctx.Global.Bus().Emit(points.EventRecordUpdated, payload, hctx) })
	return ctx, payload, nil
}

// RecordDeleted fires vdb.record.deleted from vdb.write.delete.emit.
func (h *Handlers) RecordDeleted(ctx any, p any) (any, any, error) {
	hctx := ctx.(framework.HandlerContext)
	payload, err := payloads.Decode[payloads.WriteDeletePayload](p)
	if err != nil {
		return ctx, nil, fmt.Errorf("write.delete.emit: %w", err)
	}
	h.rows(payload.ConnectionID, func() { hctx.Global.Bus().Emit(points.EventRecordDeleted, payload, hctx) })
	return ctx, payload, nil
}

// TableTruncated fires vdb.table.truncated from vdb.write.truncate.emit.
func (h *Handlers) TableTruncated(ctx any, p any) (any, any, error) {
	hctx := ctx.(framework.HandlerContext)
	payload, err := payloads.Decode[payloads.WriteTruncatePayload](p)
	if err != nil {
		return ctx, nil, fmt.Errorf("write.truncate.emit: %w", err)
	}
	h.rows(payload.ConnectionID, func() { hctx.Global.Bus().Emit(points.EventTableTruncated, payload, hctx) })
	return ctx, payload, nil
}
