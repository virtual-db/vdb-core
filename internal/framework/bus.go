package framework

import (
	"fmt"
	"log/slog"
	"sync"
	"time"
)

// EventFunc is the signature for all event subscribers.
// Returning a non-nil error is logged but does not affect other subscribers
// or the publisher (fire-and-forget delivery semantics).
type EventFunc func(ctx any, payload any) error

// EventBus is the event-dispatch surface exposed to handlers via ctx.Global.Bus().
type EventBus interface {
	Emit(name string, payload any, ctx ...HandlerContext)
}

// noopBus is a no-op EventBus returned by GlobalContext.Bus() on the zero value.
type noopBus struct{}

func (noopBus) Emit(_ string, _ any, _ ...HandlerContext) {}

// Queue delivers to one subscriber, one event at a time, in the order the
// events were raised. Each plug-in has its own, so a slow one delays only
// itself. It grows while its subscriber lags: Emit never waits.
type Queue struct {
	mu      sync.Mutex
	pending []func()
	idle    chan struct{} // closed when the running delivery empties the queue; nil when idle
}

// NewQueue returns an empty Queue.
func NewQueue() *Queue { return &Queue{} }

func (q *Queue) push(f func()) {
	q.mu.Lock()
	defer q.mu.Unlock()
	q.pending = append(q.pending, f)
	if q.idle == nil {
		q.idle = make(chan struct{})
		go q.run()
	}
}

func (q *Queue) run() {
	for {
		q.mu.Lock()
		if len(q.pending) == 0 {
			close(q.idle)
			q.idle, q.pending = nil, nil
			q.mu.Unlock()
			return
		}
		f := q.pending[0]
		q.pending[0] = nil
		q.pending = q.pending[1:]
		q.mu.Unlock()
		f()
	}
}

// Wait returns once everything queued has been delivered, or after timeout.
func (q *Queue) Wait(timeout time.Duration) {
	q.mu.Lock()
	idle := q.idle
	q.mu.Unlock()
	if idle == nil {
		return
	}
	select {
	case <-idle:
	case <-time.After(timeout):
	}
}

type subscription struct {
	q  *Queue
	fn EventFunc
}

// Bus is the VDB Core event bus.
type Bus struct {
	mu     sync.RWMutex
	subs   map[string][]subscription // a key is a declared event
	host   *Queue                    // the in-process subscribers'
	global *GlobalContext
}

// NewBus constructs a Bus. global must be a pointer to the App's global field so
// that Bus.Emit always reads the post-seal GlobalContext value.
func NewBus(global *GlobalContext) *Bus {
	return &Bus{subs: map[string][]subscription{}, host: NewQueue(), global: global}
}

// DeclareEvent registers name as a known event. Declaring it again is a no-op.
func (b *Bus) DeclareEvent(name string) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if _, ok := b.subs[name]; !ok {
		b.subs[name] = nil
	}
}

// Subscribe attaches fn to name. The subscribers attached this way share one
// queue. Returns an error if name was not declared.
func (b *Bus) Subscribe(name string, fn EventFunc) error {
	return b.SubscribeOn(b.host, name, fn)
}

// SubscribeOn attaches fn to name, delivered through q.
func (b *Bus) SubscribeOn(q *Queue, name string, fn EventFunc) error {
	b.mu.Lock()
	defer b.mu.Unlock()
	subs, ok := b.subs[name]
	if !ok {
		return fmt.Errorf("framework: event %q not declared", name)
	}
	b.subs[name] = append(subs, subscription{q: q, fn: fn})
	return nil
}

// Emit queues name for all subscribers and returns. ctx is optional; when
// omitted a HandlerContext carrying the current sealed GlobalContext is
// injected.
func (b *Bus) Emit(name string, payload any, ctx ...HandlerContext) {
	emitCtx := HandlerContext{Global: *b.global}
	if len(ctx) > 0 {
		emitCtx = ctx[0]
	}
	b.mu.RLock()
	defer b.mu.RUnlock()
	subs, ok := b.subs[name]
	if !ok {
		slog.Warn(fmt.Sprintf("event %q raised but not declared; ignoring", name), "pkg", "framework")
		return
	}
	for _, s := range subs {
		fn := s.fn
		s.q.push(func() {
			if err := fn(emitCtx, payload); err != nil {
				slog.Warn(fmt.Sprintf("subscriber error for event %q: %v", name, err), "pkg", "framework")
			}
		})
	}
}
