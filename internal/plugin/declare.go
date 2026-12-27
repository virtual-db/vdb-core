// Package plugin — declare.go
package plugin

import (
	"encoding/json"
	"fmt"
	"log/slog"
	"net"

	"github.com/virtual-db/vdb-core/internal/framework"
)

// readDeclare reads the opening "declare" notification from a freshly connected
// plugin.
func (m *Manager) readDeclare(inst *pluginInstance, rawConn net.Conn, bus *framework.Bus) (*pluginConn, error) {
	pc := newPluginConn(rawConn, inst, bus)

	line, err := pc.readNextLine()
	if err != nil {
		return nil, fmt.Errorf("reading declare notification: %w", err)
	}

	var envelope struct {
		JSONRPC string          `json:"jsonrpc"`
		Method  string          `json:"method"`
		Params  json.RawMessage `json:"params"`
	}
	if err := json.Unmarshal(line, &envelope); err != nil {
		return nil, fmt.Errorf("malformed declare message: %w", err)
	}
	if envelope.Method != "declare" {
		return nil, fmt.Errorf("expected declare notification, got method %q", envelope.Method)
	}

	var params DeclareParams
	if err := json.Unmarshal(envelope.Params, &params); err != nil {
		return nil, fmt.Errorf("malformed declare params: %w", err)
	}
	inst.declare = params

	pc.callTimeout = m.callTimeout
	return pc, nil
}

// declare registers the pipelines and events a plugin owns. Every plugin's are
// declared before any plugin is wired, so that one may use another's whichever
// was loaded first.
func declare(inst *pluginInstance, bus *framework.Bus, pipe *framework.Pipeline) {
	for _, pd := range inst.declare.PipelineDeclarations {
		if len(pd.Points) == 0 {
			slog.Warn(fmt.Sprintf("plugin %q: pipeline %q has no points; skipping declaration", inst.id, pd.Name), "pkg", "plugin")
			continue
		}
		if !pipe.DeclarePipeline(pd.Name, pd.Points) {
			slog.Warn(fmt.Sprintf("plugin %q: pipeline %q is already declared; skipping declaration", inst.id, pd.Name), "pkg", "plugin")
		}
	}
	for _, event := range inst.declare.EventDeclarations {
		bus.DeclareEvent(event)
	}
}

// wire registers a plugin's pipeline handlers and event subscriptions and
// starts its inbound reader goroutine.
func wire(inst *pluginInstance, pc *pluginConn, bus *framework.Bus, pipe *framework.Pipeline) {
	for _, h := range inst.declare.PipelineHandlers {
		h := h
		if err := pipe.Attach(h.Point, h.Priority, func(ctx any, p any) (any, any, error) {
			result, err := pc.sendHandlePipelinePoint(h.Point, p)
			return ctx, result, err
		}); err != nil {
			slog.Warn(fmt.Sprintf("plugin %q: cannot register handler at point %q: %v", inst.id, h.Point, err), "pkg", "plugin")
		}
	}

	// One queue for all of a plugin's events, so it is told of them in order.
	for _, event := range inst.declare.EventSubscriptions {
		event := event
		if err := bus.SubscribeOn(pc.events, event, func(_ any, p any) error {
			if err := pc.sendHandleEvent(event, p); err != nil {
				slog.Warn(fmt.Sprintf("plugin %q: handle_event %q failed: %v", inst.id, event, err), "pkg", "plugin")
			}
			return nil
		}); err != nil {
			slog.Warn(fmt.Sprintf("plugin %q: cannot subscribe to event %q: %v", inst.id, event, err), "pkg", "plugin")
		}
	}

	pc.start()
}
