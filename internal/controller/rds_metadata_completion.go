package controller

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
}

func NewRDSMetadataCompletions() *RDSMetadataCompletions {
	return &RDSMetadataCompletions{completed: map[string]time.Time{}}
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
