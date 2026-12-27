// Package plugin — protocol.go
// Application-level protocol methods: the read loop and all outbound
// request/notification helpers that speak the higher-level plugin protocol.
package plugin

import (
	"encoding/json"
	"fmt"
	"log/slog"
)

// readLoop drains the scanner until EOF or error, dispatching every inbound
// message to the appropriate handler.
func (c *pluginConn) readLoop() {
	for c.scanner.Scan() {
		line := c.scanner.Bytes()

		var msg rpcResponse
		if err := json.Unmarshal(line, &msg); err != nil {
			slog.Warn(fmt.Sprintf("plugin %q: malformed inbound message: %v", c.inst.id, err), "pkg", "plugin")
			continue
		}

		switch {
		case msg.Method == "emit_event":
			c.handleEmitEvent(msg)

		case msg.ID != nil && msg.Method == "":
			id := *msg.ID
			c.pendMu.Lock()
			ch, ok := c.pending[id]
			if ok {
				delete(c.pending, id)
			}
			c.pendMu.Unlock()
			if ok {
				ch <- msg
			} else {
				slog.Warn(fmt.Sprintf("plugin %q: response for unknown id %d; discarding", c.inst.id, id), "pkg", "plugin")
			}

		default:
			slog.Warn(fmt.Sprintf("plugin %q: unrecognised inbound message: method=%q hasID=%v",
				c.inst.id, msg.Method, msg.ID != nil), "pkg", "plugin")
		}
	}

	err := c.scanner.Err()
	if err != nil {
		slog.Warn(fmt.Sprintf("plugin %q: read loop exited with error: %v", c.inst.id, err), "pkg", "plugin")
		_ = c.conn.Close()
	}
	if c.lost != nil {
		c.lost(err)
	}
	c.failPending(err)
}

// handleEmitEvent processes an emit_event request from the plugin: forwards it
// onto the bus if the plugin declared the event, and answers. A message with no
// id is forwarded the same way and not answered.
func (c *pluginConn) handleEmitEvent(msg rpcResponse) {
	err := c.emitDeclared(msg.Params)
	if err != nil {
		slog.Warn(fmt.Sprintf("plugin %q: emit_event: %v", c.inst.id, err), "pkg", "plugin")
	}
	if msg.ID == nil {
		return
	}
	reply := struct {
		JSONRPC string    `json:"jsonrpc"`
		Result  *struct{} `json:"result,omitempty"`
		Error   *rpcError `json:"error,omitempty"`
		ID      int64     `json:"id"`
	}{JSONRPC: "2.0", ID: *msg.ID}
	if err != nil {
		reply.Error = &rpcError{Code: -32602, Message: err.Error()}
	} else {
		reply.Result = &struct{}{}
	}
	if err := c.writeMessage(reply); err != nil {
		slog.Warn(fmt.Sprintf("plugin %q: failed to answer emit_event: %v", c.inst.id, err), "pkg", "plugin")
	}
}

func (c *pluginConn) emitDeclared(params json.RawMessage) error {
	var p emitEventParams
	if err := json.Unmarshal(params, &p); err != nil {
		return fmt.Errorf("malformed params: %w", err)
	}
	for _, name := range c.inst.declare.EventDeclarations {
		if name == p.Event {
			c.bus.Emit(p.Event, p.Payload)
			return nil
		}
	}
	return fmt.Errorf("undeclared event %q", p.Event)
}

// sendHandlePipelinePoint sends a handle_pipeline_point request to the plugin
// and returns the decoded result payload.
func (c *pluginConn) sendHandlePipelinePoint(point string, payload any) (any, error) {
	raw, err := c.sendRequest("handle_pipeline_point", pipelineParams{
		Point:   point,
		Payload: payload,
	}, c.callTimeout)
	if err != nil {
		return nil, err
	}
	var r pipelineResult
	if err := json.Unmarshal(raw, &r); err != nil {
		return nil, fmt.Errorf("plugin %q: unmarshal pipeline result: %w", c.inst.id, err)
	}
	if len(r.Error) > 0 && string(r.Error) != "null" {
		return nil, fmt.Errorf("plugin %q: %s", c.inst.id, refusal(r.Error))
	}
	var out any
	if err := json.Unmarshal(r.Payload, &out); err != nil {
		return nil, fmt.Errorf("plugin %q: unmarshal payload: %w", c.inst.id, err)
	}
	return out, nil
}

// refusal is the message of a result's "error".
func refusal(raw json.RawMessage) string {
	var s string
	if json.Unmarshal(raw, &s) == nil {
		return s
	}
	var e rpcError
	if json.Unmarshal(raw, &e) == nil && e.Message != "" {
		return e.Message
	}
	return string(raw)
}

// sendHandleEvent delivers an event notification to the plugin (fire-and-forget).
func (c *pluginConn) sendHandleEvent(event string, payload any) error {
	return c.sendNotification("handle_event", eventParams{
		Event:   event,
		Payload: payload,
	})
}

// sendShutdown sends a shutdown request and waits for the plugin's ack.
func (c *pluginConn) sendShutdown() error {
	_, err := c.sendRequest("shutdown", struct{}{}, 0)
	return err
}
