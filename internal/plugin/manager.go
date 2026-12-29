// Package plugin manages plugin lifecycle and JSON-RPC dispatch.
package plugin

import (
	"errors"
	"fmt"
	"log/slog"
	"os"
	"os/exec"
	"path/filepath"
	"sync"
	"sync/atomic"
	"time"

	"github.com/virtual-db/vdb-core/internal/framework"
)

// Manager discovers plugin manifests, launches subprocesses, and owns the
// collection of active plugin connections for the duration of the process.
type Manager struct {
	pluginDir   string
	plugins     []*pluginInstance
	timeout     time.Duration
	callTimeout time.Duration
	failed      chan error  // the first plug-in lost while VDB was running
	stopping    atomic.Bool // Shutdown was called: plug-ins are meant to exit
}

// Failed delivers the first failure of a connected plug-in. VDB cannot go on
// without one: whatever it would have refused would be let through.
func (m *Manager) Failed() <-chan error { return m.failed }

func (m *Manager) fail(err error) {
	if m.stopping.Load() {
		return
	}
	select {
	case m.failed <- err:
	default:
	}
}

// pluginInstance represents one loaded plugin.
type pluginInstance struct {
	id       string
	manifest Manifest
	declare  DeclareParams
	cmd      *exec.Cmd
	conn     *pluginConn
	mu       sync.Mutex
	failed   bool
	done     chan struct{}
}

const defaultCallTimeout = 60 * time.Second

// SetCallTimeout sets how long a pipeline call may take: zero keeps the
// default, negative removes the limit. Called before ConnectAll.
func (m *Manager) SetCallTimeout(d time.Duration) {
	if d != 0 {
		m.callTimeout = d
	}
}

// NewManager creates a Manager that will scan pluginDir for plugins at ConnectAll time.
func NewManager(pluginDir string, timeout time.Duration) *Manager {
	if timeout <= 0 {
		timeout = 10 * time.Second
	}
	return &Manager{
		pluginDir:   pluginDir,
		timeout:     timeout,
		callTimeout: defaultCallTimeout,
		failed:      make(chan error, 1),
	}
}

// ConnectAll scans pluginDir, launches every plugin it finds, wires pipeline
// handler and event subscription adapters into bus and pipe, and starts each
// plugin's inbound reader goroutine. A plugin that cannot be loaded as its
// manifest and declaration say is an error, and none is left running.
func (m *Manager) ConnectAll(bus *framework.Bus, pipe *framework.Pipeline) (err error) {
	if m.pluginDir == "" {
		return nil
	}
	defer func() {
		if err != nil {
			m.kill()
		}
	}()

	entries, err := os.ReadDir(m.pluginDir)
	if errors.Is(err, os.ErrNotExist) {
		slog.Warn(fmt.Sprintf("plugin: no plugin directory %q", m.pluginDir), "pkg", "plugin")
		return nil
	}
	if err != nil {
		return fmt.Errorf("plugin: read plugin directory: %w", err)
	}

	for _, entry := range entries {
		if !entry.IsDir() {
			continue
		}
		dirPath := filepath.Join(m.pluginDir, entry.Name())
		inst, rawConn, err := m.launchPlugin(dirPath)
		if errors.Is(err, errNoManifest) {
			continue
		}
		if err != nil {
			return fmt.Errorf("plugin: failed to launch plugin in %q: %w", dirPath, err)
		}

		pConn, err := m.readDeclare(inst, rawConn, bus)
		if err != nil {
			_ = rawConn.Close()
			_ = inst.cmd.Process.Kill()
			_ = inst.cmd.Wait()
			return fmt.Errorf("plugin: %q declare failed: %w", inst.id, err)
		}
		pConn.lost = func(cause error) {
			if cause == nil {
				cause = errors.New("closed its connection")
			}
			m.fail(fmt.Errorf("plugin %q: %w", inst.id, cause))
		}

		inst.conn = pConn
		inst.done = make(chan struct{})
		m.plugins = append(m.plugins, inst)
	}

	for _, inst := range m.plugins {
		declare(inst, bus, pipe)
	}
	for _, inst := range m.plugins {
		if err := wire(inst, inst.conn, bus, pipe); err != nil {
			return err
		}
	}
	for _, inst := range m.plugins {
		inst.conn.start()
		slog.Warn(fmt.Sprintf("plugin: %q connected (pid %d, version %s)",
			inst.id, inst.cmd.Process.Pid, inst.manifest.Version), "pkg", "plugin")
		go m.monitorPlugin(inst)
	}
	return nil
}

// kill ends the plug-ins of a load that failed, before any is monitored.
func (m *Manager) kill() {
	for _, inst := range m.plugins {
		_ = inst.conn.Close()
		_ = inst.cmd.Process.Kill()
		_ = inst.cmd.Wait()
	}
	m.plugins = nil
}

func (m *Manager) monitorPlugin(inst *pluginInstance) {
	err := inst.cmd.Wait()

	inst.mu.Lock()
	alreadyFailed := inst.failed
	inst.failed = true
	pConn := inst.conn
	inst.mu.Unlock()

	if pConn != nil {
		_ = pConn.Close()
	}

	close(inst.done)

	if !alreadyFailed {
		if err == nil {
			err = errors.New("exit status 0")
		}
		m.fail(fmt.Errorf("plugin %q (pid %d): exited unexpectedly: %w", inst.id, inst.cmd.Process.Pid, err))
	}
}

// Shutdown gracefully terminates all live plugins.
func (m *Manager) Shutdown() {
	m.stopping.Store(true)
	var wg sync.WaitGroup
	for _, inst := range m.plugins {
		inst := inst

		inst.mu.Lock()
		failed := inst.failed
		pConn := inst.conn
		inst.mu.Unlock()

		if failed || pConn == nil {
			continue
		}

		wg.Add(1)
		go func() {
			defer wg.Done()

			// Events already raised are sent before the plugin is told to stop.
			pConn.events.Wait(m.timeout)

			shutResult := make(chan error, 1)
			go func() { shutResult <- pConn.sendShutdown() }()

			select {
			case err := <-shutResult:
				if err != nil {
					slog.Warn(fmt.Sprintf("plugin %q: shutdown request failed: %v; killing process", inst.id, err), "pkg", "plugin")
					_ = inst.cmd.Process.Kill()
				}
			case <-time.After(m.timeout):
				slog.Warn(fmt.Sprintf("plugin %q: shutdown timed out after %v; killing process",
					inst.id, m.timeout), "pkg", "plugin")
				_ = inst.cmd.Process.Kill()
			}

			select {
			case <-inst.done:
			case <-time.After(m.timeout):
				slog.Warn(fmt.Sprintf("plugin %q: process did not exit after kill; sending SIGKILL again", inst.id), "pkg", "plugin")
				_ = inst.cmd.Process.Kill()
				select {
				case <-inst.done:
				case <-time.After(2 * time.Second):
					slog.Warn(fmt.Sprintf("plugin %q: process still alive after second kill; giving up", inst.id), "pkg", "plugin")
				}
			}
		}()
	}
	wg.Wait()
}

// Transforms returns every column a connected plugin declared it transforms,
// as "database.table.column".
func (m *Manager) Transforms() []string {
	var out []string
	for _, inst := range m.plugins {
		inst.mu.Lock()
		out = append(out, inst.declare.Transforms...)
		inst.mu.Unlock()
	}
	return out
}
