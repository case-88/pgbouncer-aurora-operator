package v1alpha1

import (
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

func TestPgBouncerAuroraDeepCopySeparatesMutableFields(t *testing.T) {
	replicas := int32(2)
	terminationGrace := int64(10)
	now := metav1.Now()
	resource := &PgBouncerAurora{
		ObjectMeta: metav1.ObjectMeta{Name: "sample", Labels: map[string]string{"a": "b"}},
		Spec: PgBouncerAuroraSpec{
			PgBouncer: PgBouncerSpec{
				Config: PgBouncerConfigSpec{
					PgBouncer: map[string]string{"pool_mode": "transaction"},
					Databases: map[string]map[string]string{"*": {"user": "svc"}},
				},
				Reader: ReaderOverrideSpec{InstanceOverrides: []InstanceOverrideSpec{{
					Name:    "db-1",
					Enabled: boolPtr(true),
					Config: PgBouncerConfigSpec{
						PgBouncer: map[string]string{"default_pool_size": "100"},
						Databases: map[string]map[string]string{"*": {"pool_size": "100"}},
					},
				}}},
				PgBouncerWorkloadSpec: PgBouncerWorkloadSpec{
					Replicas:                      &replicas,
					TerminationGracePeriodSeconds: &terminationGrace,
					Labels:                        map[string]string{"pod": "label"},
					Annotations:                   map[string]string{"pod": "annotation"},
					NodeSelector:                  map[string]string{"pool": "db"},
					Affinity:                      &corev1.Affinity{},
					Tolerations:                   []corev1.Toleration{{Key: "db"}},
					PodSecurityContext:            &corev1.PodSecurityContext{},
					ContainerSecurityContext:      &corev1.SecurityContext{},
					LivenessProbe:                 &corev1.Probe{},
					ReadinessProbe:                &corev1.Probe{},
					Sidecars:                      []corev1.Container{{Name: "sidecar", Env: []corev1.EnvVar{{Name: "A", Value: "B"}}}},
					Volumes:                       []corev1.Volume{{Name: "extra"}},
					VolumeMounts:                  []corev1.VolumeMount{{Name: "extra", MountPath: "/extra"}},
				},
			},
			Services: ServicesSpec{
				Writer: ServiceRoleSpec{Annotations: map[string]string{"k": "v"}},
				Reader: ReaderServiceSpec{},
			},
		},
		Status: PgBouncerAuroraStatus{
			OperatorClaim:         OperatorClaimStatus{OperatorID: "operator-a", LeaseName: "pgba-claim-sample", LastClaimTime: &now},
			LastMonitorTime:       &now,
			LastAppliedMembership: MembershipStatus{Writer: []string{"db-1"}},
			FailoverWindow:        FailoverWindowStatus{OldWriter: "db-old", NewWriter: "db-new", StartedAt: &now, ExpiresAt: &now},
			RDSMetadataGates: []RDSMetadataGateStatus{{
				Scenario:             RDSMetadataGateReaderReappearance,
				Target:               "db-1",
				Dispatch:             RDSMetadataDispatchUrgent,
				Scope:                RDSMetadataScopeReaderIdentityReconcile,
				EvidenceRefreshedAt:  &now,
				StartedAt:            &now,
				Deadline:             &now,
				LastAttemptAt:        &now,
				LastCompletedAt:      &now,
				LastEnqueueFailureAt: &now,
			}},
			AgentCompatibility: AgentCompatibilityStatus{
				Phase: AgentCompatibilityPhaseMismatch,
				IncompatiblePods: []AgentContractPodStatus{{
					Pod:                      "sample-writer-0",
					SupportedContractVersion: 2,
				}},
				UnacknowledgedPods: []string{"sample-reader-db-1-0"},
			},
			AgentUpgrade: AgentUpgradeStatus{
				PendingDeployments:   []string{"sample-reader-db-1"},
				CompletedDeployments: []string{"sample-reader-db-2"},
				RetainedDeployments:  []string{"sample-reader-db-old"},
				ObsoleteDeployments:  []string{"sample-reader-db-writer"},
				NextWindowTime:       &now,
			},
			MissingInstances:       []MissingInstanceStatus{{InstanceName: "db-old", ReplacementToken: "missing-old", FirstMissingTime: &now, LastMissingTime: &now}},
			RetiredReaderResources: []RetiredReaderStatus{{InstanceName: "db-writer", RetiredAt: &now}},
			Instances:              []InstanceStatus{{InstanceName: "db-1", ReplacementToken: "missing-current", Healthy: true}},
			Conditions:             []metav1.Condition{{Type: "Ready", Status: metav1.ConditionTrue}},
		},
	}
	resource.Spec.PgBouncer.Resources.Requests = corev1.ResourceList{}

	copied := resource.DeepCopy()
	*copied.Spec.PgBouncer.Replicas = 3
	*copied.Spec.PgBouncer.TerminationGracePeriodSeconds = 30
	copied.Spec.PgBouncer.Config.PgBouncer["pool_mode"] = "session"
	copied.Spec.PgBouncer.Config.Databases["*"]["user"] = "other"
	copied.Spec.PgBouncer.Labels["pod"] = "changed"
	copied.Spec.PgBouncer.Annotations["pod"] = "changed"
	copied.Spec.PgBouncer.NodeSelector["pool"] = "other"
	copied.Spec.PgBouncer.Tolerations[0].Key = "other"
	copied.Spec.PgBouncer.Sidecars[0].Env[0].Value = "C"
	copied.Spec.PgBouncer.Volumes[0].Name = "other"
	copied.Spec.PgBouncer.VolumeMounts[0].MountPath = "/other"
	*copied.Spec.PgBouncer.Reader.InstanceOverrides[0].Enabled = false
	copied.Spec.PgBouncer.Reader.InstanceOverrides[0].Config.PgBouncer["default_pool_size"] = "200"
	copied.Spec.PgBouncer.Reader.InstanceOverrides[0].Config.Databases["*"]["pool_size"] = "200"
	copied.Spec.Services.Writer.Annotations["k"] = "changed"
	copied.Status.LastAppliedMembership.Writer[0] = "db-2"
	copied.Status.FailoverWindow.StartedAt.Time = copied.Status.FailoverWindow.StartedAt.Add(time.Second)
	copied.Status.FailoverWindow.ExpiresAt.Time = copied.Status.FailoverWindow.ExpiresAt.Add(time.Second)
	copied.Status.RDSMetadataGates[0].Target = "changed"
	copied.Status.RDSMetadataGates[0].EvidenceRefreshedAt.Time = copied.Status.RDSMetadataGates[0].EvidenceRefreshedAt.Add(time.Second)
	copied.Status.RDSMetadataGates[0].StartedAt.Time = copied.Status.RDSMetadataGates[0].StartedAt.Add(time.Second)
	copied.Status.RDSMetadataGates[0].Deadline.Time = copied.Status.RDSMetadataGates[0].Deadline.Add(time.Second)
	copied.Status.RDSMetadataGates[0].LastAttemptAt.Time = copied.Status.RDSMetadataGates[0].LastAttemptAt.Add(time.Second)
	copied.Status.RDSMetadataGates[0].LastCompletedAt.Time = copied.Status.RDSMetadataGates[0].LastCompletedAt.Add(time.Second)
	copied.Status.RDSMetadataGates[0].LastEnqueueFailureAt.Time = copied.Status.RDSMetadataGates[0].LastEnqueueFailureAt.Add(time.Second)
	copied.Status.AgentCompatibility.IncompatiblePods[0].Pod = "changed"
	copied.Status.AgentCompatibility.UnacknowledgedPods[0] = "changed"
	copied.Status.AgentUpgrade.PendingDeployments[0] = "changed"
	copied.Status.AgentUpgrade.CompletedDeployments[0] = "changed"
	copied.Status.AgentUpgrade.RetainedDeployments[0] = "changed"
	copied.Status.AgentUpgrade.ObsoleteDeployments[0] = "changed"
	copied.Status.AgentUpgrade.NextWindowTime.Time = copied.Status.AgentUpgrade.NextWindowTime.Add(time.Second)
	copied.Status.OperatorClaim.LastClaimTime.Time = copied.Status.OperatorClaim.LastClaimTime.Add(time.Second)
	copied.Status.LastMonitorTime.Time = copied.Status.LastMonitorTime.Add(time.Second)
	copied.Status.MissingInstances[0].FirstMissingTime.Time = copied.Status.MissingInstances[0].FirstMissingTime.Add(time.Second)
	copied.Status.MissingInstances[0].ReplacementToken = "changed"
	copied.Status.RetiredReaderResources[0].RetiredAt.Time = copied.Status.RetiredReaderResources[0].RetiredAt.Add(time.Second)
	copied.Status.Instances[0].Healthy = false
	copied.Status.Instances[0].ReplacementToken = "changed"
	copied.Status.Conditions[0].Status = metav1.ConditionFalse

	if *resource.Spec.PgBouncer.Replicas != 2 {
		t.Fatalf("replicas alias detected")
	}
	if *resource.Spec.PgBouncer.TerminationGracePeriodSeconds != 10 {
		t.Fatalf("termination grace alias detected")
	}
	if resource.Spec.PgBouncer.Config.PgBouncer["pool_mode"] != "transaction" {
		t.Fatalf("config.pgbouncer alias detected")
	}
	if resource.Spec.PgBouncer.Config.Databases["*"]["user"] != "svc" {
		t.Fatalf("config.databases alias detected")
	}
	if resource.Spec.PgBouncer.Labels["pod"] != "label" ||
		resource.Spec.PgBouncer.Annotations["pod"] != "annotation" ||
		resource.Spec.PgBouncer.NodeSelector["pool"] != "db" ||
		resource.Spec.PgBouncer.Tolerations[0].Key != "db" ||
		resource.Spec.PgBouncer.Sidecars[0].Env[0].Value != "B" ||
		resource.Spec.PgBouncer.Volumes[0].Name != "extra" ||
		resource.Spec.PgBouncer.VolumeMounts[0].MountPath != "/extra" {
		t.Fatalf("pod alias detected")
	}
	if resource.Spec.PgBouncer.Reader.InstanceOverrides[0].Config.PgBouncer["default_pool_size"] != "100" {
		t.Fatalf("instance override alias detected")
	}
	if !*resource.Spec.PgBouncer.Reader.InstanceOverrides[0].Enabled {
		t.Fatalf("instance override enabled pointer alias detected")
	}
	if resource.Spec.PgBouncer.Reader.InstanceOverrides[0].Config.Databases["*"]["pool_size"] != "100" {
		t.Fatalf("instance database override alias detected")
	}
	if resource.Spec.Services.Writer.Annotations["k"] != "v" {
		t.Fatalf("annotation alias detected")
	}
	if resource.Status.LastAppliedMembership.Writer[0] != "db-1" || !resource.Status.Instances[0].Healthy || resource.Status.Conditions[0].Status != metav1.ConditionTrue {
		t.Fatalf("status alias detected: %#v", resource.Status)
	}
	if resource.Status.MissingInstances[0].FirstMissingTime.Time.Equal(copied.Status.MissingInstances[0].FirstMissingTime.Time) {
		t.Fatalf("missing instance time alias detected")
	}
	if resource.Status.OperatorClaim.LastClaimTime.Time.Equal(copied.Status.OperatorClaim.LastClaimTime.Time) {
		t.Fatalf("operator claim time alias detected")
	}
	if resource.Status.LastMonitorTime.Time.Equal(copied.Status.LastMonitorTime.Time) {
		t.Fatalf("last monitor time alias detected")
	}
	if resource.Status.FailoverWindow.StartedAt.Time.Equal(copied.Status.FailoverWindow.StartedAt.Time) ||
		resource.Status.FailoverWindow.ExpiresAt.Time.Equal(copied.Status.FailoverWindow.ExpiresAt.Time) {
		t.Fatalf("failover window alias detected")
	}
	if resource.Status.AgentUpgrade.PendingDeployments[0] != "sample-reader-db-1" ||
		resource.Status.AgentUpgrade.CompletedDeployments[0] != "sample-reader-db-2" ||
		resource.Status.AgentUpgrade.RetainedDeployments[0] != "sample-reader-db-old" ||
		resource.Status.AgentUpgrade.ObsoleteDeployments[0] != "sample-reader-db-writer" ||
		resource.Status.AgentUpgrade.NextWindowTime.Time.Equal(copied.Status.AgentUpgrade.NextWindowTime.Time) {
		t.Fatalf("agent upgrade status alias detected")
	}
	if resource.Status.AgentCompatibility.IncompatiblePods[0].Pod != "sample-writer-0" ||
		resource.Status.AgentCompatibility.UnacknowledgedPods[0] != "sample-reader-db-1-0" {
		t.Fatalf("agent compatibility status alias detected")
	}
	if resource.Status.RDSMetadataGates[0].Target != "db-1" ||
		resource.Status.RDSMetadataGates[0].EvidenceRefreshedAt.Time.Equal(copied.Status.RDSMetadataGates[0].EvidenceRefreshedAt.Time) ||
		resource.Status.RDSMetadataGates[0].StartedAt.Time.Equal(copied.Status.RDSMetadataGates[0].StartedAt.Time) ||
		resource.Status.RDSMetadataGates[0].Deadline.Time.Equal(copied.Status.RDSMetadataGates[0].Deadline.Time) ||
		resource.Status.RDSMetadataGates[0].LastAttemptAt.Time.Equal(copied.Status.RDSMetadataGates[0].LastAttemptAt.Time) ||
		resource.Status.RDSMetadataGates[0].LastCompletedAt.Time.Equal(copied.Status.RDSMetadataGates[0].LastCompletedAt.Time) ||
		resource.Status.RDSMetadataGates[0].LastEnqueueFailureAt.Time.Equal(copied.Status.RDSMetadataGates[0].LastEnqueueFailureAt.Time) {
		t.Fatalf("RDS metadata gate status alias detected")
	}
	if resource.Status.RetiredReaderResources[0].RetiredAt.Time.Equal(copied.Status.RetiredReaderResources[0].RetiredAt.Time) {
		t.Fatalf("retired reader status alias detected")
	}
	if resource.Status.MissingInstances[0].ReplacementToken != "missing-old" || resource.Status.Instances[0].ReplacementToken != "missing-current" {
		t.Fatalf("replacement tokens were not copied independently")
	}
}

func boolPtr(value bool) *bool {
	return &value
}
