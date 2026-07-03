package main

import (
	"context"
	"testing"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
)

func TestDetectDeploymentIdentityFromReplicaSetOwnerChain(t *testing.T) {
	scheme := runtime.NewScheme()
	if err := corev1.AddToScheme(scheme); err != nil {
		t.Fatal(err)
	}
	if err := appsv1.AddToScheme(scheme); err != nil {
		t.Fatal(err)
	}
	controller := true
	pod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "operator-abc",
			Namespace: "db",
			OwnerReferences: []metav1.OwnerReference{{
				Kind:       "ReplicaSet",
				Name:       "operator-7d9c",
				Controller: &controller,
			}},
		},
	}
	replicaSet := &appsv1.ReplicaSet{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "operator-7d9c",
			Namespace: "db",
			OwnerReferences: []metav1.OwnerReference{{
				Kind:       "Deployment",
				Name:       "operator",
				Controller: &controller,
			}},
		},
	}
	c := fake.NewClientBuilder().WithScheme(scheme).WithObjects(pod, replicaSet).Build()

	identity, err := detectDeploymentIdentity(context.Background(), c, "db", "operator-abc")
	if err != nil {
		t.Fatal(err)
	}
	if identity.OperatorID != "db/operator" {
		t.Fatalf("operator identity mismatch: %#v", identity)
	}
	if identity.LeaderElectionID != "db-operator.pgbouncer-aurora.io" {
		t.Fatalf("leader election identity mismatch: %#v", identity)
	}
}

func TestDetectDeploymentIdentityReturnsEmptyWithoutPodEnv(t *testing.T) {
	identity, err := detectDeploymentIdentity(context.Background(), nil, "", "")
	if err != nil {
		t.Fatal(err)
	}
	if identity != (deploymentIdentity{}) {
		t.Fatalf("identity should be empty: %#v", identity)
	}
}

func TestEffectiveLeaderElectionIDPrefersFlagEnvDeploymentFallback(t *testing.T) {
	detected := newDeploymentIdentity("db", "operator")
	t.Setenv("LEADER_ELECTION_ID", "env-id")
	if got, source := effectiveLeaderElectionID(" flag-id ", detected); got != "flag-id" || source != "flag" {
		t.Fatalf("flag leader election ID mismatch: got=%q source=%q", got, source)
	}
	if got, source := effectiveLeaderElectionID("", detected); got != "env-id" || source != "env" {
		t.Fatalf("env leader election ID mismatch: got=%q source=%q", got, source)
	}
	t.Setenv("LEADER_ELECTION_ID", "")
	if got, source := effectiveLeaderElectionID("", detected); got != "db-operator.pgbouncer-aurora.io" || source != "deployment" {
		t.Fatalf("detected leader election ID mismatch: got=%q source=%q", got, source)
	}
	if got, source := effectiveLeaderElectionID("", deploymentIdentity{}); got != defaultLeaderElectionID || source != "fallback" {
		t.Fatalf("fallback leader election ID mismatch: got=%q source=%q", got, source)
	}
}

func TestEffectiveOperatorIDPrefersFlagEnvDeploymentLeaderID(t *testing.T) {
	detected := newDeploymentIdentity("db", "operator")
	t.Setenv("OPERATOR_ID", "env-operator")
	if got, source := effectiveOperatorID(" flag-operator ", detected, "leader-id"); got != "flag-operator" || source != "flag" {
		t.Fatalf("flag operator ID mismatch: got=%q source=%q", got, source)
	}
	if got, source := effectiveOperatorID("", detected, "leader-id"); got != "env-operator" || source != "env" {
		t.Fatalf("env operator ID mismatch: got=%q source=%q", got, source)
	}
	t.Setenv("OPERATOR_ID", "")
	if got, source := effectiveOperatorID("", detected, "leader-id"); got != "db/operator" || source != "deployment" {
		t.Fatalf("detected operator ID mismatch: got=%q source=%q", got, source)
	}
	if got, source := effectiveOperatorID("", deploymentIdentity{}, "leader-id"); got != "leader-id" || source != "leader-election-id" {
		t.Fatalf("leader fallback operator ID mismatch: got=%q source=%q", got, source)
	}
}

func TestDetectDeploymentIdentityErrorsWithoutDeploymentOwner(t *testing.T) {
	scheme := runtime.NewScheme()
	if err := corev1.AddToScheme(scheme); err != nil {
		t.Fatal(err)
	}
	pod := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: "operator", Namespace: "db"}}
	c := fake.NewClientBuilder().WithScheme(scheme).WithObjects(pod).Build()
	if _, err := detectDeploymentIdentity(context.Background(), c, "db", "operator"); err == nil {
		t.Fatal("standalone pod should not produce a deployment identity")
	}
	if err := c.Get(context.Background(), types.NamespacedName{Namespace: "db", Name: "operator"}, &corev1.Pod{}); err != nil {
		t.Fatal(err)
	}
}
