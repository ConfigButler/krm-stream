package gateway

import (
	"context"
	"sync"
)

// ObserveBackend reports the watches a backend holds open: ObservationUpstreamWatchOpened once a watch
// opens, and ObservationUpstreamWatchClosed once when it is stopped. An attempt that fails reports
// neither. The observations carry the Scope and no Projection.
//
// Wrap the backend inside a SharedBackend, not the SharedBackend itself, to count what the API server
// serves rather than what subscribers join:
//
//	gateway.NewSharedBackend(gateway.ObserveBackend(upstream, observer), options)
//
// To tell identities apart, such as each caller's own watches from the shared ones, give each an
// observer of its own. A nil observer returns the backend unchanged.
func ObserveBackend(backend Backend, observer Observer) Backend {
	if observer == nil {
		return backend
	}
	return &observedBackend{backend: backend, observer: observer}
}

type observedBackend struct {
	backend  Backend
	observer Observer
}

func (b *observedBackend) Watch(ctx context.Context, scope Scope) (Watcher, error) {
	w, err := b.backend.Watch(ctx, scope)
	if err != nil {
		return nil, err
	}
	b.observer.Observe(Observation{Kind: ObservationUpstreamWatchOpened, Scope: scope})
	return &observedWatcher{Watcher: w, closed: sync.OnceFunc(func() {
		b.observer.Observe(Observation{Kind: ObservationUpstreamWatchClosed, Scope: scope})
	})}, nil
}

type observedWatcher struct {
	Watcher
	closed func()
}

func (w *observedWatcher) Stop() {
	w.Watcher.Stop()
	w.closed()
}
