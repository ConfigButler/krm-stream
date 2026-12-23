package gateway

import (
	"context"
	"net/http"
	"sync/atomic"
	"testing"
	"time"
)

func recheckCount(r *Rechecks) int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return len(r.streams)
}

func TestRequestedRecheckEndsOnlyTheDeniedStream(t *testing.T) {
	upstream := newFakeUpstream()
	shared := NewSharedBackend(upstream, SharedOptions{})
	rechecks := new(Rechecks)
	var revoked atomic.Bool
	var bobChecks atomic.Int32
	g := &Gateway{StreamConfig: StreamConfig{
		Authorizer: AuthorizerFunc(func(_ context.Context, p Principal, _ Scope) error {
			if p == "bob" {
				bobChecks.Add(1)
			}
			if p == "alice" && revoked.Load() {
				return Forbidden("revoked")
			}
			return nil
		}),
		Clients:  func(context.Context, string, Principal) (Backend, error) { return shared, nil },
		Rechecks: rechecks, // no interval: only a request can check a quiet stream
	}}
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	alice, bob := make(reauthEvents, 32), make(reauthEvents, 32)
	aDone, bDone := make(chan error, 1), make(chan error, 1)
	go func() { aDone <- g.Stream(ctx, "alice", sharedScopeUnderTest, "", alice) }()
	go func() { bDone <- g.Stream(ctx, "bob", sharedScopeUnderTest, "", bob) }()
	upstream.send(WatchEvent{Type: WatchBookmark, InitialEventsEnd: true})
	awaitEvent(t, alice, EventSynced)
	awaitEvent(t, bob, EventSynced)

	revoked.Store(true)
	if n := rechecks.Request(func(p Principal) bool { return p == "alice" }); n != 1 {
		t.Fatalf("matched %d streams, want 1", n)
	}
	if ev := awaitEvent(t, alice, EventError); ev.Code != CodeForbidden || !ev.Terminal {
		t.Fatalf("not a terminal denial: %+v", ev)
	}
	<-aDone
	if n := bobChecks.Load(); n != 1 {
		t.Fatalf("bob was checked %d times, want only at opening", n)
	}
	if n := rechecks.Request(nil); n != 1 {
		t.Fatalf("a nil match found %d streams, want bob's alone", n)
	}
	upstream.send(WatchEvent{Type: WatchAdded, Object: obj("u", "cm", "1")})
	awaitEvent(t, bob, EventAdded)
	cancel()
	<-bDone
	if n := recheckCount(rechecks); n != 0 {
		t.Fatalf("%d ended streams are still registered", n)
	}
}

// Access withdrawn while a check runs, after that check read the old answer, must not be missed:
// neither at opening nor during an earlier recheck.
func TestRecheckRequestedDuringACheckRunsAnother(t *testing.T) {
	for name, during := range map[string]int32{"opening": 1, "recheck": 2} {
		t.Run(name, func(t *testing.T) {
			upstream := newFakeUpstream()
			rechecks := new(Rechecks)
			var calls atomic.Int32
			g := &Gateway{StreamConfig: StreamConfig{
				Authorizer: AuthorizerFunc(func(context.Context, Principal, Scope) error {
					switch n := calls.Add(1); {
					case n == during:
						// This check already holds its answer; the change comes now.
						if rechecks.Request(nil) != 1 {
							t.Error("the stream could not be reached during a check")
						}
						return nil
					case n > during:
						return Forbidden("revoked")
					default:
						return nil
					}
				}),
				Clients:  func(context.Context, string, Principal) (Backend, error) { return upstream, nil },
				Rechecks: rechecks,
			}}
			ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
			defer cancel()
			events := make(reauthEvents, 32)
			done := make(chan error, 1)
			go func() { done <- g.Stream(ctx, "alice", sharedScopeUnderTest, "", events) }()
			if during > 1 {
				awaitEvent(t, events, EventReset)
				rechecks.Request(nil)
			}
			if ev := awaitEvent(t, events, EventError); ev.Code != CodeForbidden || !ev.Terminal {
				t.Fatalf("not a terminal denial: %+v", ev)
			}
			<-done
			if n := calls.Load(); n != during+1 {
				t.Fatalf("%d checks, want %d", n, during+1)
			}
		})
	}
}

func TestPendingRecheckRequestsCoalesce(t *testing.T) {
	rechecks := new(Rechecks)
	wake, unregister := rechecks.register("alice")
	defer unregister()
	for range 100 {
		rechecks.Request(nil) // never blocks, though nobody is reading
	}
	<-wake
	select {
	case <-wake:
		t.Fatal("requests made before a check starts must be answered by that one check")
	default:
	}
}

func TestRechecksRequireAWriteTimeoutOverHTTP(t *testing.T) {
	options := Options{
		Principal: func(*http.Request) (Principal, error) { return "alice", nil },
		StreamConfig: StreamConfig{
			Authorizer: AllowAll{},
			Clients:    func(context.Context, string, Principal) (Backend, error) { return newFakeUpstream(), nil },
			Rechecks:   new(Rechecks),
		},
	}
	func() {
		defer func() {
			if recover() == nil {
				t.Error("Handler accepted Rechecks without a WriteTimeout")
			}
		}()
		Handler(options)
	}()
	options.WriteTimeout = time.Second
	Handler(options)
}
