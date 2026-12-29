package core_test

import (
	"encoding/json"
	"fmt"
	"net"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	core "github.com/virtual-db/vdb-core"
)

// TestHelperPlugin is not a test: it is the plug-in the tests below launch. It
// declares what VDB_HELPER_DECLARE says, then exits after a moment.
func TestHelperPlugin(t *testing.T) {
	decl := os.Getenv("VDB_HELPER_DECLARE")
	if decl == "" {
		return
	}
	conn, err := net.Dial("unix", os.Getenv("VDB_SOCKET"))
	if err != nil {
		os.Exit(2)
	}
	fmt.Fprintf(conn, `{"jsonrpc":"2.0","method":"declare","params":%s}`+"\n", decl)
	time.Sleep(200 * time.Millisecond)
	os.Exit(3)
}

// run starts VDB with one plug-in and returns what Run returned.
func runWithPlugin(t *testing.T, declare string) error {
	t.Helper()
	dir := t.TempDir()
	plug := filepath.Join(dir, "helper")
	if err := os.Mkdir(plug, 0o755); err != nil {
		t.Fatal(err)
	}
	manifest, _ := json.Marshal(map[string]any{"name": "helper",
		"command": []string{os.Args[0], "-test.run=^TestHelperPlugin$"},
		"env":     map[string]string{"VDB_HELPER_DECLARE": declare}})
	if err := os.WriteFile(filepath.Join(plug, "manifest.json"), manifest, 0o644); err != nil {
		t.Fatal(err)
	}
	app := core.New(core.Config{PluginDir: dir})
	done := make(chan error, 1)
	go func() { done <- app.Run() }()
	select {
	case err := <-done:
		return err
	case <-time.After(10 * time.Second):
		app.Stop()
		t.Fatal("VDB went on without its plug-in")
		return nil
	}
}

// VDB stops when a plug-in does, and does not start without one.
func TestPluginFailureStopsVDB(t *testing.T) {
	for declare, want := range map[string]string{
		`{}`: `plug-in failed: plugin "helper"`,
		`{"pipeline_handlers":[{"point":"vdb.no.such","priority":1}]}`: "cannot register handler",
		`[]`: "declare failed",
	} {
		if err := runWithPlugin(t, declare); err == nil || !strings.Contains(err.Error(), want) {
			t.Errorf("%s: %v, want %q", declare, err, want)
		}
	}
}
