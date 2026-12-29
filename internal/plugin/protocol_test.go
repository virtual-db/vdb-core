package plugin

import (
	"bufio"
	"encoding/json"
	"net"
	"strings"
	"testing"
	"time"

	"github.com/virtual-db/vdb-core/internal/framework"
)

// pipeConn is a started pluginConn whose plugin end is the test's.
func pipeConn(t *testing.T) (*pluginConn, net.Conn, *bufio.Scanner) {
	t.Helper()
	host, plug := net.Pipe()
	t.Cleanup(func() { _ = host.Close(); _ = plug.Close() })
	global := framework.GlobalContext{}
	inst := &pluginInstance{id: "p", declare: DeclareParams{EventDeclarations: []string{"p.done"}}}
	c := newPluginConn(host, inst, framework.NewBus(&global))
	c.bus.DeclareEvent("p.done")
	c.start()
	return c, plug, bufio.NewScanner(plug)
}

func TestPipelinePoint_ResultErrorRefuses(t *testing.T) {
	for result, want := range map[string]string{
		`{"payload":{},"error":"no"}`:                       "no",
		`{"payload":{},"error":{"message":"not that one"}}`: "not that one",
		`{"payload":{},"error":null}`:                       "",
	} {
		c, plug, in := pipeConn(t)
		done := make(chan error, 1)
		go func() {
			_, err := c.sendHandlePipelinePoint("x.y", nil)
			done <- err
		}()
		in.Scan()
		if _, err := plug.Write([]byte(`{"jsonrpc":"2.0","id":1,"result":` + result + "}\n")); err != nil {
			t.Fatal(err)
		}
		err := <-done
		if want == "" {
			if err != nil {
				t.Errorf("%s: %v", result, err)
			}
		} else if err == nil || !strings.HasSuffix(err.Error(), want) {
			t.Errorf("%s: error %v, want %q", result, err, want)
		}
	}
}

func TestEmitEvent_Answer(t *testing.T) {
	_, plug, in := pipeConn(t)
	// Without an id there is nothing to answer, and nothing may break.
	if _, err := plug.Write([]byte(`{"jsonrpc":"2.0","method":"emit_event","params":{"event":"p.done"}}` + "\n")); err != nil {
		t.Fatal(err)
	}
	for id, event := range []string{"p.done", "p.other"} {
		req, _ := json.Marshal(map[string]any{"jsonrpc": "2.0", "id": id, "method": "emit_event", "params": map[string]any{"event": event}})
		if _, err := plug.Write(append(req, '\n')); err != nil {
			t.Fatal(err)
		}
		in.Scan()
		var reply rpcResponse
		if err := json.Unmarshal(in.Bytes(), &reply); err != nil {
			t.Fatal(err)
		}
		if refused := reply.Error != nil; refused != (event == "p.other") {
			t.Errorf("%s: reply %s", event, in.Text())
		}
	}
}

func TestPipelinePoint_HungPluginIsDisconnected(t *testing.T) {
	c, plug, in := pipeConn(t)
	c.callTimeout = 50 * time.Millisecond
	go func() {
		for in.Scan() { // reads, never answers
		}
	}()
	if _, err := c.sendHandlePipelinePoint("x.y", nil); err == nil || !strings.Contains(err.Error(), "did not answer") {
		t.Fatalf("error %v", err)
	}
	if _, err := c.sendHandlePipelinePoint("x.y", nil); err == nil {
		t.Fatal("a disconnected plug-in answered")
	}
	_ = plug
}
