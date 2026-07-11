package observe

import (
	"strings"
	"sync"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

// RDSMetadataCompletions tracks, per cluster, when the metadata worker last
// completed a refresh. The discovery gates consult it so a reconcile woken by
// a refresh-completed event actually re-runs discovery and consumes the fresh
// metadata in the same pass, instead of waiting out the discovery interval.
type RDSMetadataCompletions struct {
	mu        sync.Mutex
	completed map[string]time.Time
	accepted  map[string]time.Time
	attempts  map[string]RDSMetadataAttemptResult
}

func NewRDSMetadataCompletions() *RDSMetadataCompletions {
	return &RDSMetadataCompletions{
		completed: map[string]time.Time{},
		accepted:  map[string]time.Time{},
		attempts:  map[string]RDSMetadataAttemptResult{},
	}
}

type RDSMetadataAttemptResult struct {
	CompletedAt time.Time
	Success     bool
	Status      string
	Error       string
}

// MarkAccepted records that this process successfully placed a request on the
// worker queue. A persisted request that is unknown after a process restart is
// orphaned and may be retried within its remaining attempt budget.
func (c *RDSMetadataCompletions) MarkAccepted(requestID string, acceptedAt time.Time) {
	if c == nil {
		return
	}
	requestID = strings.TrimSpace(requestID)
	if requestID == "" || acceptedAt.IsZero() {
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.accepted == nil {
		c.accepted = map[string]time.Time{}
	}
	c.accepted[requestID] = acceptedAt
	c.pruneAttemptsLocked(acceptedAt)
}

// Tracked reports whether this process knows the accepted request, either
// still pending or already completed.
func (c *RDSMetadataCompletions) Tracked(requestID string) bool {
	if c == nil {
		return false
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	requestID = strings.TrimSpace(requestID)
	_, accepted := c.accepted[requestID]
	_, completed := c.attempts[requestID]
	return accepted || completed
}

// MarkCompleted records a finished refresh for the cluster.
func (c *RDSMetadataCompletions) MarkCompleted(clusterName string, completedAt time.Time) {
	if c == nil {
		return
	}
	clusterName = strings.TrimSpace(clusterName)
	if clusterName == "" {
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.completed == nil {
		c.completed = map[string]time.Time{}
	}
	if completedAt.After(c.completed[clusterName]) {
		c.completed[clusterName] = completedAt
	}
}

// CompletedSince reports whether a refresh for the cluster finished after the
// given time. A nil tracker or unknown cluster reports false.
func (c *RDSMetadataCompletions) CompletedSince(clusterName string, since *metav1.Time) bool {
	if c == nil || since == nil {
		return false
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	completedAt, ok := c.completed[strings.TrimSpace(clusterName)]
	return ok && completedAt.After(since.Time)
}

// MarkAttempt records the outcome of one accepted worker request. Failed
// attempts are retained too so a bounded policy can retry without waiting for
// its wall-clock deadline.
func (c *RDSMetadataCompletions) MarkAttempt(requestID string, result RDSMetadataAttemptResult) {
	if c == nil {
		return
	}
	requestID = strings.TrimSpace(requestID)
	if requestID == "" || result.CompletedAt.IsZero() {
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.attempts == nil {
		c.attempts = map[string]RDSMetadataAttemptResult{}
	}
	if c.accepted == nil {
		c.accepted = map[string]time.Time{}
	}
	c.accepted[requestID] = result.CompletedAt
	if previous, ok := c.attempts[requestID]; !ok || result.CompletedAt.After(previous.CompletedAt) {
		c.attempts[requestID] = result
	}
	c.pruneAttemptsLocked(result.CompletedAt)
}

func (c *RDSMetadataCompletions) pruneAttemptsLocked(now time.Time) {
	cutoff := now.Add(-time.Hour)
	for id, attempt := range c.attempts {
		if attempt.CompletedAt.Before(cutoff) {
			delete(c.attempts, id)
		}
	}
	for id, acceptedAt := range c.accepted {
		if acceptedAt.Before(cutoff) {
			delete(c.accepted, id)
		}
	}
}

func (c *RDSMetadataCompletions) Attempt(requestID string) (RDSMetadataAttemptResult, bool) {
	if c == nil {
		return RDSMetadataAttemptResult{}, false
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	result, ok := c.attempts[strings.TrimSpace(requestID)]
	return result, ok
}
