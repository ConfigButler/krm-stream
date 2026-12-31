package gateway

import (
	"context"
	"errors"
	"sync"
	"time"
)

// The gate serializes disclosure with reauthorization. While a check is pending, this subscriber
// receives no objects. Other subscribers and the shared upstream continue independently.
type authorizationSink struct {
	mu   sync.Mutex
	sink Sink
}

func (s *authorizationSink) Emit(ctx context.Context, event Event) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := ctx.Err(); err != nil {
		return err
	}
	return s.sink.Emit(ctx, event)
}

func (g *Gateway) authorizedCycle(ctx context.Context, principal Principal, scope Scope, requested Projection, policy ProjectionPolicy, backend Backend, projection Projection, revisions map[string]map[string]redactionState, wake chan struct{}, sink Sink) error {
	if g.ReauthorizationInterval <= 0 && wake == nil {
		return g.cycle(ctx, backend, scope, projection, revisions, sink)
	}
	cycleCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	gate := &authorizationSink{sink: sink}
	done := make(chan error, 1)
	go func() {
		var tick <-chan time.Time // nil, and so silent, without an interval
		if g.ReauthorizationInterval > 0 {
			ticker := time.NewTicker(g.ReauthorizationInterval)
			defer ticker.Stop()
			tick = ticker.C
		}
		for {
			select {
			case <-cycleCtx.Done():
				done <- nil
				return
			case <-tick:
			case <-wake:
			}
			gate.mu.Lock()
			timeout := g.ReauthorizationTimeout
			if timeout <= 0 {
				timeout = 10 * time.Second
			}
			checkCtx, finish := context.WithTimeout(cycleCtx, timeout)
			err := g.Authorizer.Authorize(checkCtx, principal, scope)
			if err == nil && g.WhileOpen != nil {
				err = g.WhileOpen.Authorize(checkCtx, principal, scope)
			}
			if err == nil {
				var selected Projection
				selected, err = policy.SelectProjection(checkCtx, principal, scope, requested)
				if err == nil && selected != projection {
					err = Forbidden("stream projection authorization changed; open a new stream")
				}
			}
			if err == nil {
				err = checkCtx.Err()
			}
			// No answer in time is not a refusal. A typed error is an answer, however late.
			var answer *StreamError
			if err != nil && errors.Is(checkCtx.Err(), context.DeadlineExceeded) && !errors.As(err, &answer) {
				unanswered := UpstreamUnavailable("the access check did not finish in time; retry later", 0)
				unanswered.Cause = err
				err = unanswered
			}
			// Inspect cancellation before finish cancels the check itself. Teardown of a
			// recoverable cycle must not replace its original error with a terminal refusal.
			teardown := cycleCtx.Err() != nil && errors.Is(err, context.Canceled)
			finish()
			if teardown {
				// The check gave no answer, so its request stays pending for the next cycle.
				select {
				case wake <- struct{}{}:
				default: // one is already pending, or there are no Rechecks
				}
				gate.mu.Unlock()
				done <- nil
				return
			}
			if err != nil {
				// Fail closed even if a host returns a normally recoverable StreamError. The one
				// exception is an authority that gave no answer (unreachable, or out of time): the
				// stream still ends, but the client may reconnect later.
				se := *asStreamError(err)
				se.Terminal = se.Code != CodeUpstreamUnavailable
				cancel()
				gate.mu.Unlock()
				done <- &se
				return
			}
			gate.mu.Unlock()
		}
	}()
	err := g.cycle(cycleCtx, backend, scope, projection, revisions, gate)
	cancel()
	if authErr := <-done; authErr != nil {
		return authErr
	}
	return err
}
