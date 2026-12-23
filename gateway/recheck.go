package gateway

import "sync"

// Rechecks lets a host ask open streams to check their authorization now, when it learns that access
// may have changed, instead of waiting for ReauthorizationInterval. The zero value is ready to use.
//
//	rechecks := new(gateway.Rechecks) // set as StreamConfig.Rechecks
//	rechecks.Request(func(p gateway.Principal) bool { return p.(*User).Team == changed })
//
// A request decides nothing itself: each matching stream asks its Authorizer and projection policy
// again, exactly as a timed check does, and a denial ends that stream with a terminal error.
//
// One value may serve several Handlers or Gateways. It reaches only the streams of this process, and
// only when the host learns of a change, so keep a ReauthorizationInterval as the backstop.
type Rechecks struct {
	mu      sync.Mutex
	streams map[*recheckStream]struct{}
}

type recheckStream struct {
	principal Principal
	// wake holds at most one pending request: a check that has not started yet answers every request
	// made before it starts.
	wake chan struct{}
}

// Request asks every open stream whose principal matches to check its authorization now, and returns
// how many matched. A nil match selects every stream. It does not wait for the checks. They run at about
// the same time, each asking the Authorizer, so narrow the match when that calls the API server.
//
// Make the change visible to the Authorizer first, any decision cache included: a check that reads the
// old answer keeps the stream. A request made while a stream is opening, or while one of its checks is
// running, leads to another check, so a change made before the request is never missed.
//
// match sees the principal captured when the stream opened. It is called on the caller's goroutine,
// without a lock held.
func (r *Rechecks) Request(match func(Principal) bool) int {
	r.mu.Lock()
	streams := make([]*recheckStream, 0, len(r.streams))
	for s := range r.streams {
		streams = append(streams, s)
	}
	r.mu.Unlock()

	matched := 0
	for _, s := range streams {
		if match != nil && !match(s.principal) {
			continue
		}
		matched++
		select {
		case s.wake <- struct{}{}:
		default: // one is already pending
		}
	}
	return matched
}

// register adds a stream before its first authorization, so no request falls between the two. A nil
// Rechecks returns a nil channel, which never wakes.
func (r *Rechecks) register(principal Principal) (wake chan struct{}, unregister func()) {
	if r == nil {
		return nil, func() {}
	}
	s := &recheckStream{principal: principal, wake: make(chan struct{}, 1)}
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.streams == nil {
		r.streams = map[*recheckStream]struct{}{}
	}
	r.streams[s] = struct{}{}
	return s.wake, func() {
		r.mu.Lock()
		defer r.mu.Unlock()
		delete(r.streams, s)
	}
}
