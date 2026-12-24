package core_test

import (
	"slices"
	"testing"
	"time"

	core "github.com/virtual-db/vdb-core"
)

// eventServer is a running engine with a Source: events are only delivered
// between Run and Stop.
type eventServer struct {
	*recordingServer
	src core.Source
}

func (s eventServer) Source() core.Source { return s.src }

// eventEnv is newEnv collecting what show returns for each of the named
// events, once run has started the App.
type eventEnv struct {
	*env
	got chan string
}

func newEventEnv(t *testing.T, show func(event string, payload any) string, events ...string) *eventEnv {
	t.Helper()
	e := &eventEnv{env: newEnv(t), got: make(chan string, 100)}
	for _, name := range events {
		e.app.Subscribe(name, func(_, p any) error {
			e.got <- show(name, p)
			return nil
		})
	}
	return e
}

func (e *eventEnv) run() {
	srv := eventServer{newRecordingServer(), e.src}
	e.app.UseDriver(srv)
	done := runInBackground(e.app)
	<-srv.runStarted
	e.t.Cleanup(func() {
		e.app.Stop()
		<-done
	})
}

// want checks which events came since the last call, in any order. The bus
// delivers in the background, so it listens a little longer than the last one.
func (e *eventEnv) want(what string, want ...string) {
	e.t.Helper()
	got := []string{}
	for {
		select {
		case s := <-e.got:
			got = append(got, s)
			continue
		case <-time.After(100 * time.Millisecond):
		}
		break
	}
	slices.Sort(got)
	slices.Sort(want)
	if !slices.Equal(got, want) {
		e.t.Errorf("%s: events %q, want %q", what, got, want)
	}
}
