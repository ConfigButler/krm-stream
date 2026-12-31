package gateway

import (
	"context"
	"errors"
	"slices"
	"sync"
	"testing"
	"testing/synctest"
)

type kindLog struct {
	mu    sync.Mutex
	kinds []ObservationKind
}

func (l *kindLog) Observe(o Observation) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if o.Scope != sharedScopeUnderTest {
		panic("an observation without its scope")
	}
	l.kinds = append(l.kinds, o.Kind)
}

func (l *kindLog) want(t *testing.T, kinds ...ObservationKind) {
	t.Helper()
	l.mu.Lock()
	defer l.mu.Unlock()
	if !slices.Equal(l.kinds, kinds) {
		t.Fatalf("observed %q, want %q", l.kinds, kinds)
	}
}

func TestObserveBackendReportsEachWatchOnce(t *testing.T) {
	log := new(kindLog)
	w, err := ObserveBackend(newFakeUpstream(), log).Watch(t.Context(), sharedScopeUnderTest)
	if err != nil {
		t.Fatal(err)
	}
	log.want(t, ObservationUpstreamWatchOpened)
	w.Stop()
	w.Stop()
	log.want(t, ObservationUpstreamWatchOpened, ObservationUpstreamWatchClosed)
}

func TestObserveBackendReportsNothingForAFailedOpen(t *testing.T) {
	log, refused := new(kindLog), errors.New("refused")
	b := ObserveBackend(backendFunc(func() (Watcher, error) { return nil, refused }), log)
	if w, err := b.Watch(t.Context(), sharedScopeUnderTest); w != nil || !errors.Is(err, refused) {
		t.Fatalf("got %v, %v", w, err)
	}
	log.want(t)
}

func TestObserveBackendWithoutAnObserverIsTheBackend(t *testing.T) {
	upstream := newFakeUpstream()
	if ObserveBackend(upstream, nil) != Backend(upstream) {
		t.Fatal("wrapped for nobody")
	}
}

// Inside a SharedBackend it counts the API server's watches, not the subscribers.
func TestObserveBackendCountsSharedWatchesOnce(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		log := new(kindLog)
		shared := NewSharedBackend(ObserveBackend(newFakeUpstream(), log), SharedOptions{})
		var joined []Watcher
		for range 3 {
			w, err := shared.Watch(t.Context(), sharedScopeUnderTest)
			if err != nil {
				t.Fatal(err)
			}
			joined = append(joined, w)
		}
		joined[0].Stop()
		joined[1].Stop()
		synctest.Wait()
		log.want(t, ObservationUpstreamWatchOpened)
		joined[2].Stop()
		synctest.Wait()
		log.want(t, ObservationUpstreamWatchOpened, ObservationUpstreamWatchClosed)
	})
}

// A watch that opens after everyone who wanted it has left is still opened, and must still be closed.
func TestObserveBackendBalancesAnAbandonedOpening(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		log, open, upstream := new(kindLog), make(chan struct{}), newFakeUpstream()
		slow := backendFunc(func() (Watcher, error) {
			<-open
			return upstream.Watch(context.Background(), sharedScopeUnderTest)
		})
		shared := NewSharedBackend(ObserveBackend(slow, log), SharedOptions{})
		ctx, leave := context.WithCancel(t.Context())
		left := make(chan error, 1)
		go func() { _, err := shared.Watch(ctx, sharedScopeUnderTest); left <- err }()
		synctest.Wait()
		leave()
		if err := <-left; !errors.Is(err, context.Canceled) {
			t.Fatal(err)
		}
		close(open)
		synctest.Wait()
		log.want(t, ObservationUpstreamWatchOpened, ObservationUpstreamWatchClosed)
	})
}
