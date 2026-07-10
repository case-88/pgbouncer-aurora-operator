package control

import (
	"reflect"
	"testing"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	v1alpha1 "github.com/case-88/pgbouncer-aurora-operator/api/v1alpha1"
)

func TestDecideRetiredReadersSeparatesActiveRetainedAndObsolete(t *testing.T) {
	now := metav1.NewTime(time.Date(2026, time.July, 10, 5, 0, 0, 0, time.UTC))
	plan := DecideRetiredReaders(RetiredReaderInput{
		ActiveReaderInstances:   []string{"db-reader"},
		RetainedReaderInstances: []string{"db-missing"},
		WriterInstance:          "db-writer",
		Workloads: []ReaderWorkloadObservation{
			{Name: "sample-reader-db-reader", InstanceName: "db-reader", TrafficNone: false},
			{Name: "sample-reader-db-missing", InstanceName: "db-missing", TrafficNone: true},
			{Name: "sample-reader-db-writer", InstanceName: "db-writer", TrafficNone: true},
		},
		Retention: time.Hour,
		Now:       now,
	})

	if !reflect.DeepEqual(plan.RetainedDeployments, []string{"sample-reader-db-missing"}) {
		t.Fatalf("retained deployments = %#v", plan.RetainedDeployments)
	}
	if !reflect.DeepEqual(plan.ObsoleteDeployments, []string{"sample-reader-db-writer"}) {
		t.Fatalf("obsolete deployments = %#v", plan.ObsoleteDeployments)
	}
	if len(plan.Statuses) != 1 || plan.Statuses[0].InstanceName != "db-writer" || plan.Statuses[0].RetiredAt == nil || !plan.Statuses[0].RetiredAt.Equal(&now) {
		t.Fatalf("retired status = %#v", plan.Statuses)
	}
	if !plan.NewRetirements || plan.CleanupDue() {
		t.Fatalf("new retirement must wait for retention: %#v", plan)
	}
}

func TestDecideRetiredReadersWaitsForTrafficNoneAndWriterReadiness(t *testing.T) {
	now := metav1.NewTime(time.Date(2026, time.July, 10, 5, 0, 0, 0, time.UTC))
	past := metav1.NewTime(now.Add(-time.Hour))
	input := RetiredReaderInput{
		WriterInstance: "db-writer",
		Workloads: []ReaderWorkloadObservation{{
			Name: "sample-reader-db-writer", InstanceName: "db-writer", TrafficNone: false,
		}},
		Previous:    []v1alpha1.RetiredReaderStatus{{InstanceName: "db-writer", RetiredAt: &past}},
		Retention:   time.Hour,
		WriterReady: true,
		Now:         now,
	}

	if plan := DecideRetiredReaders(input); len(plan.Statuses) != 0 || plan.CleanupDue() {
		t.Fatalf("retirement must not start before ack-gated traffic none: %#v", plan)
	}

	input.Workloads[0].TrafficNone = true
	input.WriterReady = false
	if plan := DecideRetiredReaders(input); len(plan.Statuses) != 1 || plan.CleanupDue() {
		t.Fatalf("unready writer must block cleanup: %#v", plan)
	}

	input.WriterReady = true
	plan := DecideRetiredReaders(input)
	if plan.CleanupDeployment != "sample-reader-db-writer" || plan.CleanupInstance != "db-writer" {
		t.Fatalf("due cleanup = %#v", plan)
	}
}
