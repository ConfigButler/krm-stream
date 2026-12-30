package kube

import (
	"context"
	"fmt"
	"maps"
	"slices"
	"sync"
	"time"

	authzv1 "k8s.io/api/authorization/v1"
	"k8s.io/client-go/kubernetes"

	"github.com/ConfigButler/krm-stream/gateway"
)

const (
	// defaultDecisionTTL is the TTL when none is given.
	defaultDecisionTTL = 10 * time.Second
	// sharedReviewTimeout bounds one decision's reviews. They cannot run under any one caller's context,
	// because other callers may be waiting for the same answer.
	sharedReviewTimeout = 10 * time.Second
)

// CachedAuthorizerOptions configures a CachedAuthorizer. The zero value is ready to use.
type CachedAuthorizerOptions struct {
	// TTL is how long a decision is reused, from when its review began. Zero uses 10 seconds; a negative
	// one panics.
	TTL time.Duration

	// OnDecision receives every decision: what an interval and a TTL are chosen by. Those with Reused
	// false count how often Kubernetes was asked. Nil disables it.
	//
	// It is called synchronously and concurrently, before the checks waiting for the decision continue. It
	// must return promptly, and must not panic or call the authorizer.
	OnDecision func(Decision)
}

// Decision describes one answer of a CachedAuthorizer. It names no subject and no scope, so every field
// can be a metric.
type Decision struct {
	Outcome DecisionOutcome
	// Reused is true for a check answered by a review that an earlier check began, finished or still running.
	// Otherwise Kubernetes was asked, and this is reported once, even if the check that asked has since left.
	Reused bool
	// Took is how long Kubernetes took to answer, over both verbs. Zero when Reused.
	Took time.Duration
}

// DecisionOutcome is what a decision said.
type DecisionOutcome string

const (
	// DecisionAllowed let the check pass.
	DecisionAllowed DecisionOutcome = "allowed"
	// DecisionDenied refused it.
	DecisionDenied DecisionOutcome = "denied"
	// DecisionFailed is a review that gave no answer. It refuses the check, and is never kept.
	DecisionFailed DecisionOutcome = "failed"
)

// CachedAuthorizer is SubjectAccessReviewAuthorizer with its decisions reused for a short time. It asks
// exactly the same reviews; see NewCachedAuthorizer.
type CachedAuthorizer struct {
	subjectFor SubjectFor
	ttl        time.Duration
	onDecision func(Decision)
	// ask answers one question: a denial is an answer, an error is the lack of one.
	ask func(context.Context, Subject, gateway.Scope) (denial *gateway.StreamError, err error)

	mu        sync.Mutex
	decisions map[string]*decision
	swept     time.Time
}

// decision is one question's answer, or its review while that runs. denial and err are written before
// done is closed, and only read after.
type decision struct {
	began  time.Time
	done   chan struct{}
	denial *gateway.StreamError
	err    error
}

func (d *decision) outcome() DecisionOutcome {
	switch {
	case d.err != nil:
		return DecisionFailed
	case d.denial != nil:
		return DecisionDenied
	default:
		return DecisionAllowed
	}
}

var _ gateway.Authorizer = (*CachedAuthorizer)(nil)

// NewCachedAuthorizer authorizes like SubjectAccessReviewAuthorizer and reuses each decision, allowed or
// denied, for options.TTL from when its review began. Identical checks made at once share one review.
//
// A decision is reused only for the identical question: the complete Subject and the scope's group,
// version, resource, namespace and name. One decision covers both verbs. A review that failed is
// reported to everyone waiting for it and never reused.
//
// One instance belongs to one API server, the one cs talks to. A host with several upstreams keeps one
// instance beside each upstream's gateway.SharedBackend and selects both together, so that one server's
// answer never opens another server's objects.
//
// Reuse delays a revocation by up to the TTL, or by up to 10 seconds if that is shorter: a review still
// running is shared whatever its age, and that is its limit. Call Invalidate when you know access
// changed. subjectFor runs on every check, never from the cache, so it is the place to refuse an ended
// session.
func NewCachedAuthorizer(cs kubernetes.Interface, subjectFor SubjectFor, options CachedAuthorizerOptions) *CachedAuthorizer {
	ttl := options.TTL
	if ttl < 0 {
		panic("krm-stream/kube: the decision TTL must not be negative")
	}
	if ttl == 0 {
		ttl = defaultDecisionTTL
	}
	return &CachedAuthorizer{
		subjectFor: subjectFor,
		ttl:        ttl,
		onDecision: options.OnDecision,
		ask: func(ctx context.Context, subject Subject, scope gateway.Scope) (*gateway.StreamError, error) {
			return reviewAccess(ctx, cs, subject, scope)
		},
		decisions: map[string]*decision{},
	}
}

// Invalidate forgets every decision. An Authorize called after it returns never uses an answer whose
// review began before it, including one still in flight. Call it once the change is visible to the API
// server, and before anything that makes open streams check again.
func (c *CachedAuthorizer) Invalidate() {
	c.mu.Lock()
	defer c.mu.Unlock()
	// A review in flight still answers the callers already waiting for it, but nobody finds it here.
	c.decisions = map[string]*decision{}
}

// Authorize implements gateway.Authorizer.
func (c *CachedAuthorizer) Authorize(ctx context.Context, p gateway.Principal, scope gateway.Scope) error {
	subject, err := resolveSubject(c.subjectFor, p)
	if err != nil {
		return err
	}
	d, reused := c.decide(ctx, subject, scope)
	select {
	case <-d.done:
	case <-ctx.Done():
		return ctx.Err()
	}
	if reused {
		c.report(Decision{Outcome: d.outcome(), Reused: true})
	}
	if d.err != nil {
		return d.err
	}
	if d.denial != nil {
		return d.denial
	}
	return nil
}

func (c *CachedAuthorizer) report(decision Decision) {
	if c.onDecision != nil {
		c.onDecision(decision)
	}
}

// decide returns the decision for a question, starting its review if there is none to reuse.
func (c *CachedAuthorizer) decide(ctx context.Context, subject Subject, scope gateway.Scope) (d *decision, reused bool) {
	key := decisionKey(subject, scope)
	now := time.Now()

	c.mu.Lock()
	defer c.mu.Unlock()
	if now.Sub(c.swept) >= c.ttl {
		maps.DeleteFunc(c.decisions, func(_ string, d *decision) bool { return c.expired(d, now) })
		c.swept = now
	}
	if d := c.decisions[key]; d != nil && !c.expired(d, now) {
		return d, true
	}
	d = &decision{began: now, done: make(chan struct{})}
	c.decisions[key] = d

	// The review may outlive the caller that started it, so it keeps nothing the caller could change.
	subject = cloneSubject(subject)
	reviewCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), sharedReviewTimeout)
	go func() {
		defer cancel()
		asked := time.Now()
		d.denial, d.err = c.ask(reviewCtx, subject, scope)
		took := time.Since(asked)
		if d.err != nil {
			c.mu.Lock()
			if c.decisions[key] == d { // not one that replaced it after Invalidate
				delete(c.decisions, key)
			}
			c.mu.Unlock()
		}
		// From here, not from the check that asked: it may have left, and the reviews were sent all the same.
		c.report(Decision{Outcome: d.outcome(), Took: took})
		close(d.done)
	}()
	return d, false
}

// expired reports whether a decision is too old to reuse. One still being made never is: its timeout
// bounds it.
func (c *CachedAuthorizer) expired(d *decision, now time.Time) bool {
	select {
	case <-d.done:
		return now.Sub(d.began) >= c.ttl
	default:
		return false
	}
}

// decisionKey spells out everything a review asks except the verb. Each string is quoted, so no two
// questions share a key.
func decisionKey(s Subject, scope gateway.Scope) string {
	extra := make(map[string][]string, len(s.Extra)) // ExtraValue prints itself, unquoted
	for k, v := range s.Extra {
		extra[k] = v
	}
	return fmt.Sprintf("%q %q %q %q %q", s.User, s.UID, s.Groups, extra,
		[]string{scope.Group, scope.Version, scope.Resource, scope.Namespace, scope.Name})
}

func cloneSubject(s Subject) Subject {
	s.Groups = slices.Clone(s.Groups)
	extra := make(map[string]authzv1.ExtraValue, len(s.Extra))
	for k, v := range s.Extra {
		extra[k] = slices.Clone(v)
	}
	if s.Extra != nil {
		s.Extra = extra
	}
	return s
}
