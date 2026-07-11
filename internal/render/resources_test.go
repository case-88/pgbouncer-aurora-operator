package render

import (
	"strings"
	"testing"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"

	v1alpha1 "github.com/case-88/pgbouncer-aurora-operator/api/v1alpha1"
	"github.com/case-88/pgbouncer-aurora-operator/internal/domain"
)

func TestInstanceDeploymentUsesSafeRollingUpdateStrategy(t *testing.T) {
	owner := &v1alpha1.PgBouncerAurora{}
	owner.Name = "sample"
	deployment := InstanceDeployment(InstanceRenderInput{
		Owner:    owner,
		Instance: domain.InstancePlan{InstanceObservation: domain.InstanceObservation{Name: "db-1"}, Replicas: 2},
	})
	strategy := deployment.Spec.Strategy
	if strategy.Type != appsv1.RollingUpdateDeploymentStrategyType ||
		strategy.RollingUpdate == nil ||
		strategy.RollingUpdate.MaxUnavailable.IntVal != 0 ||
		strategy.RollingUpdate.MaxSurge.IntVal != 1 {
		t.Fatalf("deployment strategy should be safe rolling update: %#v", strategy)
	}
}

func TestInstanceDeploymentDefaultsTerminationGracePeriodToThirtySeconds(t *testing.T) {
	owner := &v1alpha1.PgBouncerAurora{}
	owner.Name = "sample"
	deployment := InstanceDeployment(InstanceRenderInput{
		Owner:    owner,
		Instance: domain.InstancePlan{InstanceObservation: domain.InstanceObservation{Name: "db-1"}, Replicas: 1},
	})
	grace := deployment.Spec.Template.Spec.TerminationGracePeriodSeconds
	if grace == nil || *grace != 30 {
		t.Fatalf("termination grace should default to 30 seconds, got %#v", grace)
	}
}

func TestInstanceDeploymentUsesConfiguredTerminationGracePeriod(t *testing.T) {
	owner := &v1alpha1.PgBouncerAurora{}
	owner.Name = "sample"
	grace := int64(45)
	owner.Spec.PgBouncer.TerminationGracePeriodSeconds = &grace
	deployment := InstanceDeployment(InstanceRenderInput{
		Owner:    owner,
		Instance: domain.InstancePlan{InstanceObservation: domain.InstanceObservation{Name: "db-1"}, Replicas: 1},
	})
	rendered := deployment.Spec.Template.Spec.TerminationGracePeriodSeconds
	if rendered == nil || *rendered != 45 {
		t.Fatalf("termination grace should use configured value, got %#v", rendered)
	}
	*rendered = 5
	if *owner.Spec.PgBouncer.TerminationGracePeriodSeconds != 45 {
		t.Fatalf("rendered termination grace must not alias spec pointer")
	}
}

func TestInstanceDeploymentUsesDbiResourceIDAsDeploymentMetadataOnly(t *testing.T) {
	owner := &v1alpha1.PgBouncerAurora{}
	owner.Name = "sample"
	owner.Spec.PgBouncer.Labels = map[string]string{LabelDbiResourceID: "user-supplied"}
	owner.Spec.PgBouncer.Annotations = map[string]string{AnnotationDbiResourceID: "user-supplied"}
	deployment := InstanceDeployment(InstanceRenderInput{
		Owner: owner,
		Instance: domain.InstancePlan{InstanceObservation: domain.InstanceObservation{
			Name:          "db-1",
			DbiResourceId: "dbi-new",
		}, Replicas: 1},
	})

	if deployment.Labels[LabelDbiResourceID] != "dbi-new" {
		t.Fatalf("deployment DBI label mismatch: %#v", deployment.Labels)
	}
	if deployment.Annotations[AnnotationDbiResourceID] != "dbi-new" {
		t.Fatalf("deployment DBI annotation mismatch: %#v", deployment.Annotations)
	}
	if value := deployment.Spec.Template.Annotations[AnnotationDbiResourceID]; value != "" {
		t.Fatalf("pod template must not carry DBI annotation: %#v", deployment.Spec.Template.Annotations)
	}
	for _, labels := range []map[string]string{deployment.Spec.Selector.MatchLabels, deployment.Spec.Template.Labels} {
		if value := labels[LabelDbiResourceID]; value != "" {
			t.Fatalf("DBI must not be used as selector or pod template label: %#v", labels)
		}
	}
}

func TestInstanceDeploymentUsesReplacementTokenAsPodRolloutNonce(t *testing.T) {
	owner := &v1alpha1.PgBouncerAurora{}
	owner.Name = "sample"
	deployment := InstanceDeployment(InstanceRenderInput{
		Owner: owner,
		Instance: domain.InstancePlan{
			InstanceObservation: domain.InstanceObservation{Name: "db-1"},
			ReplacementToken:    "missing-2026-07-11T01:00:00Z",
			Replicas:            1,
		},
	})
	want := "missing-2026-07-11T01:00:00Z"
	if deployment.Annotations[AnnotationReplacementToken] != want ||
		deployment.Spec.Template.Annotations[AnnotationReplacementToken] != want {
		t.Fatalf("replacement token must reach the Pod template: deployment=%#v template=%#v", deployment.Annotations, deployment.Spec.Template.Annotations)
	}
}

func TestRoleServiceSelector(t *testing.T) {
	owner := &v1alpha1.PgBouncerAurora{}
	owner.Name = "sample"
	owner.Spec.Services.Writer.Name = "writer"
	svc := RoleService(owner, v1alpha1.RoleWriter)
	if svc.Name != "sample-writer" {
		t.Fatalf("service name = %s", svc.Name)
	}
	if svc.Spec.Selector[LabelWriter] != "true" {
		t.Fatalf("selector mismatch: %#v", svc.Spec.Selector)
	}
	if svc.Spec.Selector[LabelTraffic] != TrafficTrueValue {
		t.Fatalf("traffic selector mismatch: %#v", svc.Spec.Selector)
	}
	reader := RoleService(owner, v1alpha1.RoleReader)
	if reader.Spec.Selector[LabelReader] != "true" || reader.Spec.Selector[LabelAny] != "" {
		t.Fatalf("reader selector should use reader membership in normal mode: %#v", reader.Spec.Selector)
	}
	readerFallback := RoleService(owner, v1alpha1.RoleReader, true)
	if readerFallback.Spec.Selector[LabelAny] != "true" || readerFallback.Spec.Selector[LabelReader] != "" {
		t.Fatalf("reader selector should use member-any in fallback mode: %#v", readerFallback.Spec.Selector)
	}
	if readerFallback.Spec.Selector[LabelTraffic] != TrafficTrueValue {
		t.Fatalf("fallback reader selector must keep traffic gate: %#v", readerFallback.Spec.Selector)
	}
	if svc.Spec.Ports[0].TargetPort.StrVal != "pgbouncer" {
		t.Fatalf("targetPort should use named container port: %#v", svc.Spec.Ports[0])
	}
	if svc.Spec.Ports[0].Protocol != corev1.ProtocolTCP {
		t.Fatalf("protocol should be explicitly rendered: %#v", svc.Spec.Ports[0])
	}
	if svc.Labels[LabelServiceRole] != string(v1alpha1.RoleWriter) {
		t.Fatalf("service role label mismatch: %#v", svc.Labels)
	}
	if svc.Labels[LabelAppName] != AppNameValue ||
		svc.Labels[LabelAppComponent] != AppComponentValue ||
		svc.Labels[LabelAppInstance] != "sample" ||
		svc.Labels[LabelAppManagedBy] != ManagedByValue ||
		svc.Labels[LabelAppPartOf] != AppPartOfValue {
		t.Fatalf("standard app labels missing: %#v", svc.Labels)
	}
}

func TestRoleServiceDefaultName(t *testing.T) {
	owner := &v1alpha1.PgBouncerAurora{}
	owner.Name = "sample"
	if svc := RoleService(owner, v1alpha1.RoleWriter); svc == nil || svc.Name != "sample-writer" {
		t.Fatalf("writer service should be rendered by default: %#v", svc)
	}
}

func TestListenPortConfigDrivesDeploymentAndServices(t *testing.T) {
	owner := &v1alpha1.PgBouncerAurora{}
	owner.Name = "sample"
	owner.Spec.PgBouncer.Image = "db/pgbouncer:1.25.2"
	owner.Spec.PgBouncer.Config.PgBouncer = map[string]string{"listen_port": "15432"}
	instance := domain.InstancePlan{InstanceObservation: domain.InstanceObservation{Name: "db-1"}, Replicas: 1}

	deployment := InstanceDeployment(InstanceRenderInput{Owner: owner, Instance: instance})
	container := deployment.Spec.Template.Spec.Containers[0]
	if container.Ports[0].ContainerPort != 15432 {
		t.Fatalf("container port mismatch: %#v", container.Ports[0])
	}
	if container.ReadinessProbe.TCPSocket.Port.IntVal != 15432 ||
		container.LivenessProbe.TCPSocket.Port.IntVal != 15432 {
		t.Fatalf("probe ports should follow listen_port: readiness=%#v liveness=%#v", container.ReadinessProbe, container.LivenessProbe)
	}

	for _, svc := range []*corev1.Service{
		InstanceService(owner, instance),
		RoleService(owner, v1alpha1.RoleWriter),
	} {
		port := svc.Spec.Ports[0]
		if port.Port != 15432 {
			t.Fatalf("%s service port mismatch: %#v", svc.Name, port)
		}
		if port.TargetPort.StrVal != "pgbouncer" {
			t.Fatalf("%s targetPort should use named container port: %#v", svc.Name, port)
		}
	}
}

func TestResourceNamesAreStableDNSLabels(t *testing.T) {
	clusterName := "sample-pgbouncer-aurora-operator-cluster-name"
	instanceName := "example-aurora-postgresql-instance-identifier-with-long-suffix"

	instanceResourceName := InstanceResourceName(clusterName, instanceName)
	if len(instanceResourceName) > 63 {
		t.Fatalf("instance resource name too long: %s (%d)", instanceResourceName, len(instanceResourceName))
	}
	if instanceResourceName != InstanceResourceName(clusterName, instanceName) {
		t.Fatalf("instance resource name must be stable")
	}
	if instanceResourceName == clusterName+"-"+instanceName {
		t.Fatalf("long instance resource name should be shortened")
	}

	roleServiceName := RoleServiceName(clusterName, "writer")
	if len(roleServiceName) > 63 {
		t.Fatalf("role service name too long: %s (%d)", roleServiceName, len(roleServiceName))
	}
	if roleServiceName != RoleServiceName(clusterName, "writer") {
		t.Fatalf("role service name must be stable")
	}
}

func TestInstanceResourceNameShortensOnlyWhenCombinedNameExceedsDNSLabelLimit(t *testing.T) {
	shortCluster := "pg-poc"
	shortInstance := "pg-poc-3"
	shortName := InstanceResourceName(shortCluster, shortInstance)
	if shortName != "pg-poc-reader-pg-poc-3" {
		t.Fatalf("short name should remain readable, got %s", shortName)
	}

	longInstance := "aurora-instance-name-that-is-valid-but-makes-combined-resource-name-exceed-limit"
	longName := InstanceResourceName(shortCluster, longInstance)
	if len(longName) > 63 {
		t.Fatalf("long resource name too long: %s (%d)", longName, len(longName))
	}
	if longName == shortCluster+"-"+longInstance {
		t.Fatalf("long combined name should be shortened")
	}
	if !strings.HasPrefix(longName, "pg-poc-reader-aurora-instance-name") {
		t.Fatalf("long name should keep readable prefix, got %s", longName)
	}
	if !isDNSLabel(longName) {
		t.Fatalf("long name is not a DNS label: %s", longName)
	}
}

func TestResourceNamesAreNormalizedDNSLabels(t *testing.T) {
	name := RoleServiceName("cluster.with.dot", "Writer_Service")
	if name != "cluster-with-dot-writer-service" {
		t.Fatalf("normalized name = %s", name)
	}
	if !isDNSLabel(name) {
		t.Fatalf("not a DNS label: %s", name)
	}

	long := InstanceResourceName("cluster.with.dot.and-long-name", "Instance_With_Invalid_Chars_And_A_Very_Long_Suffix")
	if len(long) > 63 || !isDNSLabel(long) {
		t.Fatalf("invalid long DNS label: %s (%d)", long, len(long))
	}
}

func TestClusterLabelValueAndAnnotationForLongClusterName(t *testing.T) {
	owner := &v1alpha1.PgBouncerAurora{}
	owner.Name = "cluster.with.dot.and-a-very-long-name-that-exceeds-kubernetes-label-value-limit"
	deployment := InstanceDeployment(InstanceRenderInput{
		Owner:    owner,
		Instance: domain.InstancePlan{InstanceObservation: domain.InstanceObservation{Name: "db-1"}, Replicas: 1},
	})
	clusterLabel := deployment.Spec.Template.Labels[LabelCluster]
	if len(clusterLabel) > 63 || !isDNSLabel(clusterLabel) {
		t.Fatalf("invalid cluster label: %s (%d)", clusterLabel, len(clusterLabel))
	}
	if deployment.Spec.Template.Annotations[AnnotationClusterName] != owner.Name {
		t.Fatalf("cluster annotation mismatch: %#v", deployment.Spec.Template.Annotations)
	}
	if deployment.Spec.Selector.MatchLabels[LabelCluster] != clusterLabel {
		t.Fatalf("selector cluster label mismatch: %#v", deployment.Spec.Selector.MatchLabels)
	}
	if deployment.Spec.Template.Labels[LabelAppInstance] != clusterLabel {
		t.Fatalf("app instance label should use safe cluster label: %#v", deployment.Spec.Template.Labels)
	}
}

func TestInstanceDeploymentConfigHashChangesWithPgBouncerConfig(t *testing.T) {
	owner := &v1alpha1.PgBouncerAurora{}
	owner.Name = "sample"
	owner.Spec.PgBouncer.AuthFileSecretRef.Name = "pgbouncer-userlist"
	owner.Spec.PgBouncer.Config.PgBouncer = map[string]string{"pool_mode": "transaction"}
	owner.Spec.PgBouncer.Config.Databases = map[string]map[string]string{"*": {"user": "svc"}}
	instance := domain.InstancePlan{InstanceObservation: domain.InstanceObservation{Name: "db-1", Endpoint: "db-1.example", Port: 5432}, Replicas: 1}

	first := InstanceDeployment(InstanceRenderInput{Owner: owner, Instance: instance})
	firstHash := first.Spec.Template.Annotations[AnnotationConfigHash]
	if firstHash == "" || first.Annotations[AnnotationConfigHash] != firstHash {
		t.Fatalf("config hash annotation missing: object=%#v template=%#v", first.Annotations, first.Spec.Template.Annotations)
	}

	owner.Spec.PgBouncer.Config.PgBouncer["pool_mode"] = "session"
	second := InstanceDeployment(InstanceRenderInput{Owner: owner, Instance: instance})
	if second.Spec.Template.Annotations[AnnotationConfigHash] == firstHash {
		t.Fatalf("config hash should change when pgbouncer config changes: %s", firstHash)
	}
}

func TestInstanceDeploymentAuthFileHashUsesInputWhenProvided(t *testing.T) {
	owner := &v1alpha1.PgBouncerAurora{}
	owner.Name = "sample"
	owner.Spec.PgBouncer.AuthFileSecretRef.Name = "pgbouncer-userlist"
	instance := domain.InstancePlan{InstanceObservation: domain.InstanceObservation{Name: "db-1"}, Replicas: 1}

	first := InstanceDeployment(InstanceRenderInput{Owner: owner, Instance: instance, AuthFileHash: "secret-metadata-token"})
	firstHash := first.Spec.Template.Annotations[AnnotationAuthFileHash]
	if firstHash != "secret-metadata-token" || first.Annotations[AnnotationAuthFileHash] != firstHash {
		t.Fatalf("auth ref hash annotation missing: object=%#v template=%#v", first.Annotations, first.Spec.Template.Annotations)
	}
}

func TestInstanceDeploymentAuthFileHashFallsBackToSecretRef(t *testing.T) {
	owner := &v1alpha1.PgBouncerAurora{}
	owner.Name = "sample"
	owner.Spec.PgBouncer.AuthFileSecretRef.Name = "pgbouncer-userlist"
	instance := domain.InstancePlan{InstanceObservation: domain.InstanceObservation{Name: "db-1"}, Replicas: 1}

	first := InstanceDeployment(InstanceRenderInput{Owner: owner, Instance: instance})
	firstHash := first.Spec.Template.Annotations[AnnotationAuthFileHash]
	owner.Spec.PgBouncer.AuthFileSecretRef.Name = "pgbouncer-userlist-v2"
	second := InstanceDeployment(InstanceRenderInput{Owner: owner, Instance: instance})
	if firstHash == "" || second.Spec.Template.Annotations[AnnotationAuthFileHash] == firstHash {
		t.Fatalf("auth ref hash should change when auth secret ref changes: %s", firstHash)
	}
}

func TestInstanceDeploymentAuthFileMountPathFollowsConfig(t *testing.T) {
	owner := &v1alpha1.PgBouncerAurora{}
	owner.Name = "sample"
	owner.Spec.PgBouncer.Image = "db/pgbouncer:1.25.2"
	owner.Spec.PgBouncer.AuthFileSecretRef.Name = "pgbouncer-userlist"
	owner.Spec.PgBouncer.Config.PgBouncer = map[string]string{"auth_file": "/tmp/userlist.txt"}
	instance := domain.InstancePlan{InstanceObservation: domain.InstanceObservation{Name: "db-1"}, Replicas: 1}

	deployment := InstanceDeployment(InstanceRenderInput{Owner: owner, Instance: instance})
	mount, ok := volumeMountByName(deployment.Spec.Template.Spec.Containers[0].VolumeMounts, "auth-file")
	if !ok || mount.MountPath != "/tmp/userlist.txt" || mount.SubPath != "userlist.txt" || !mount.ReadOnly {
		t.Fatalf("auth file mount mismatch: %#v", mount)
	}
}

func TestInstanceDeploymentAuthFileMountPathIgnoresInstanceOverride(t *testing.T) {
	owner := &v1alpha1.PgBouncerAurora{}
	owner.Name = "sample"
	owner.Spec.PgBouncer.Image = "db/pgbouncer:1.25.2"
	owner.Spec.PgBouncer.AuthFileSecretRef.Name = "pgbouncer-userlist"
	owner.Spec.PgBouncer.Config.PgBouncer = map[string]string{"auth_file": "/base/userlist.txt"}
	owner.Spec.PgBouncer.Reader.InstanceOverrides = []v1alpha1.InstanceOverrideSpec{{
		Name: "db-1",
		Config: v1alpha1.PgBouncerConfigSpec{
			PgBouncer: map[string]string{"auth_file": "/override/userlist.txt"},
		},
	}}

	overrideDeployment := InstanceDeployment(InstanceRenderInput{
		Owner:    owner,
		Instance: domain.InstancePlan{InstanceObservation: domain.InstanceObservation{Name: "db-1"}, Replicas: 1},
	})
	overrideMount, ok := volumeMountByName(overrideDeployment.Spec.Template.Spec.Containers[0].VolumeMounts, "auth-file")
	if !ok || overrideMount.MountPath != "/base/userlist.txt" {
		t.Fatalf("instance override must not change auth file mount path: %#v", overrideMount)
	}

	baseDeployment := InstanceDeployment(InstanceRenderInput{
		Owner:    owner,
		Instance: domain.InstancePlan{InstanceObservation: domain.InstanceObservation{Name: "db-2"}, Replicas: 1},
	})
	baseMount, ok := volumeMountByName(baseDeployment.Spec.Template.Spec.Containers[0].VolumeMounts, "auth-file")
	if !ok || baseMount.MountPath != "/base/userlist.txt" {
		t.Fatalf("base auth file mount mismatch: %#v", baseMount)
	}
}

func isDNSLabel(value string) bool {
	if value == "" || len(value) > 63 {
		return false
	}
	for i, char := range value {
		if (char >= 'a' && char <= 'z') || (char >= '0' && char <= '9') {
			continue
		}
		if char == '-' && i > 0 && i < len(value)-1 {
			continue
		}
		return false
	}
	return true
}

func TestInstanceDeploymentSetsRoleMembershipTemplateLabels(t *testing.T) {
	owner := &v1alpha1.PgBouncerAurora{}
	owner.Name = "sample"
	deployment := InstanceDeployment(InstanceRenderInput{Owner: owner, Instance: domain.InstancePlan{InstanceObservation: domain.InstanceObservation{Name: "db-1", Role: domain.RoleWriter}, Replicas: 1}})
	if deployment.Spec.Template.Labels[LabelWriter] != "true" {
		t.Fatalf("deployment template should include writer membership label: %#v", deployment.Spec.Template.Labels)
	}
	if _, ok := deployment.Spec.Template.Labels[LabelReader]; ok {
		t.Fatalf("deployment template must not include reader membership label for writer: %#v", deployment.Spec.Template.Labels)
	}
	if deployment.Spec.Template.Labels[LabelRole] != string(domain.RoleWriter) {
		t.Fatalf("deployment template should include role label: %#v", deployment.Spec.Template.Labels)
	}
	if deployment.Spec.Template.Labels[LabelAny] != "true" {
		t.Fatalf("deployment template should include member-any label: %#v", deployment.Spec.Template.Labels)
	}
	if deployment.Spec.Template.Labels[LabelTraffic] != TrafficTrueValue {
		t.Fatalf("deployment template should include traffic label: %#v", deployment.Spec.Template.Labels)
	}
	if _, ok := deployment.Spec.Selector.MatchLabels[LabelWriter]; ok {
		t.Fatalf("deployment selector must not include writer membership label: %#v", deployment.Spec.Selector.MatchLabels)
	}
	if _, ok := deployment.Spec.Selector.MatchLabels[LabelRole]; ok {
		t.Fatalf("deployment selector must not include role label: %#v", deployment.Spec.Selector.MatchLabels)
	}
	if _, ok := deployment.Spec.Selector.MatchLabels[LabelTraffic]; ok {
		t.Fatalf("deployment selector must not include traffic label: %#v", deployment.Spec.Selector.MatchLabels)
	}
	if _, ok := deployment.Spec.Selector.MatchLabels[LabelAny]; ok {
		t.Fatalf("deployment selector must not include any membership label: %#v", deployment.Spec.Selector.MatchLabels)
	}
	if deployment.Labels[LabelRole] != string(domain.RoleWriter) {
		t.Fatalf("deployment object should expose role label: %#v", deployment.Labels)
	}
	if _, ok := deployment.Labels[LabelWriter]; ok {
		t.Fatalf("deployment object labels should not include membership label: %#v", deployment.Labels)
	}
	if _, ok := deployment.Labels[LabelTraffic]; ok {
		t.Fatalf("deployment object labels should not include traffic label: %#v", deployment.Labels)
	}
}

func TestInstanceDeploymentUsesTrafficIntent(t *testing.T) {
	owner := &v1alpha1.PgBouncerAurora{}
	owner.Name = "sample"
	deployment := InstanceDeployment(InstanceRenderInput{
		Owner:    owner,
		Instance: domain.InstancePlan{InstanceObservation: domain.InstanceObservation{Name: "db-1", Role: domain.RoleReader}, Replicas: 1},
		Traffic:  TrafficFalseValue,
	})
	if deployment.Spec.Template.Labels[LabelReader] != "true" {
		t.Fatalf("deployment template should include reader membership label: %#v", deployment.Spec.Template.Labels)
	}
	if deployment.Spec.Template.Labels[LabelTraffic] != TrafficFalseValue {
		t.Fatalf("deployment template should use requested traffic label: %#v", deployment.Spec.Template.Labels)
	}
	if _, ok := deployment.Labels[LabelTraffic]; ok {
		t.Fatalf("deployment object labels should not expose traffic label: %#v", deployment.Labels)
	}
}

func TestInstanceDeploymentMergesExplicitPodMetadataAndScheduling(t *testing.T) {
	owner := &v1alpha1.PgBouncerAurora{}
	owner.Name = "sample"
	owner.Spec.PgBouncer.Image = "db/pgbouncer:1.25.2"
	owner.Spec.PgBouncer.AuthFileSecretRef.Name = "users"
	owner.Spec.PgBouncer.Labels = map[string]string{
		"custom":       "label",
		LabelInstance:  "must-be-overridden",
		LabelManagedBy: "must-be-overridden",
	}
	owner.Spec.PgBouncer.Annotations = map[string]string{"custom": "annotation"}
	owner.Spec.PgBouncer.NodeSelector = map[string]string{"pool": "db"}
	owner.Spec.PgBouncer.ImagePullSecrets = []corev1.LocalObjectReference{{Name: "pull-secret"}}
	owner.Spec.PgBouncer.Sidecars = []corev1.Container{{Name: "sidecar", Image: "busybox"}}
	owner.Spec.PgBouncer.Volumes = []corev1.Volume{{Name: "extra"}}
	owner.Spec.PgBouncer.TopologySpreadConstraints = []corev1.TopologySpreadConstraint{{
		MaxSkew:           1,
		TopologyKey:       "topology.kubernetes.io/zone",
		WhenUnsatisfiable: corev1.ScheduleAnyway,
	}}
	replicas := int32(2)

	deployment := InstanceDeployment(InstanceRenderInput{Owner: owner, Instance: domain.InstancePlan{InstanceObservation: domain.InstanceObservation{Name: "db-1"}, Replicas: replicas}})
	template := deployment.Spec.Template
	if template.Labels["custom"] != "label" || template.Labels[LabelInstance] != "db-1" || template.Labels[LabelManagedBy] != ManagedByValue {
		t.Fatalf("labels not merged with required override: %#v", template.Labels)
	}
	if template.Annotations["custom"] != "annotation" || template.Annotations[AnnotationClusterName] != "sample" {
		t.Fatalf("annotations not preserved: %#v", template.Annotations)
	}
	if template.Spec.NodeSelector["pool"] != "db" || template.Spec.ImagePullSecrets[0].Name != "pull-secret" {
		t.Fatalf("pod spec scheduling fields not preserved: %#v", template.Spec)
	}
	if len(template.Spec.Containers) != 2 || template.Spec.Containers[0].Name != "pgbouncer" || template.Spec.Containers[1].Name != "sidecar" {
		t.Fatalf("containers not merged: %#v", template.Spec.Containers)
	}
	if !hasVolume(template.Spec.Volumes, "extra") || !hasVolume(template.Spec.Volumes, "config") || !hasVolume(template.Spec.Volumes, "auth-file") {
		t.Fatalf("volumes not merged: %#v", template.Spec.Volumes)
	}
	if len(template.Spec.TopologySpreadConstraints) != 1 {
		t.Fatalf("topology spread constraints should preserve explicit pgbouncer settings: %#v", template.Spec.TopologySpreadConstraints)
	}
}

func TestInstanceDeploymentMergesExplicitPodOptions(t *testing.T) {
	owner := &v1alpha1.PgBouncerAurora{}
	owner.Name = "sample"
	owner.Spec.PgBouncer.Image = "db/pgbouncer:1.25.2"
	owner.Spec.PgBouncer.AuthFileSecretRef.Name = "users"
	runAsNonRoot := true
	readOnlyRootFilesystem := true
	owner.Spec.PgBouncer.Labels = map[string]string{
		"pod":         "label",
		LabelInstance: "must-be-overridden",
	}
	owner.Spec.PgBouncer.Annotations = map[string]string{"pod": "annotation"}
	owner.Spec.PgBouncer.ServiceAccountName = "pgbouncer-sa"
	owner.Spec.PgBouncer.NodeSelector = map[string]string{"pool": "db"}
	owner.Spec.PgBouncer.Tolerations = []corev1.Toleration{{Key: "db", Operator: corev1.TolerationOpExists}}
	owner.Spec.PgBouncer.PriorityClassName = "db-high"
	owner.Spec.PgBouncer.RuntimeClassName = "runc"
	owner.Spec.PgBouncer.PodSecurityContext = &corev1.PodSecurityContext{RunAsNonRoot: &runAsNonRoot}
	owner.Spec.PgBouncer.ContainerSecurityContext = &corev1.SecurityContext{ReadOnlyRootFilesystem: &readOnlyRootFilesystem}
	owner.Spec.PgBouncer.ReadinessProbe = &corev1.Probe{ProbeHandler: corev1.ProbeHandler{Exec: &corev1.ExecAction{Command: []string{"true"}}}}
	owner.Spec.PgBouncer.LivenessProbe = &corev1.Probe{ProbeHandler: corev1.ProbeHandler{Exec: &corev1.ExecAction{Command: []string{"true"}}}}
	owner.Spec.PgBouncer.Sidecars = []corev1.Container{{Name: "sidecar", Image: "busybox"}}
	owner.Spec.PgBouncer.Volumes = []corev1.Volume{{Name: "extra"}}
	owner.Spec.PgBouncer.VolumeMounts = []corev1.VolumeMount{{Name: "extra", MountPath: "/extra"}}

	deployment := InstanceDeployment(InstanceRenderInput{Owner: owner, Instance: domain.InstancePlan{InstanceObservation: domain.InstanceObservation{Name: "db-1"}, Replicas: 1}})
	template := deployment.Spec.Template
	if template.Labels["pod"] != "label" || template.Labels[LabelInstance] != "db-1" {
		t.Fatalf("pod labels not merged with required override: %#v", template.Labels)
	}
	if template.Annotations["pod"] != "annotation" || template.Annotations[AnnotationClusterName] != "sample" {
		t.Fatalf("pod annotations not merged: %#v", template.Annotations)
	}
	if template.Spec.ServiceAccountName != "pgbouncer-sa" ||
		template.Spec.NodeSelector["pool"] != "db" ||
		len(template.Spec.Tolerations) != 1 ||
		template.Spec.PriorityClassName != "db-high" ||
		template.Spec.RuntimeClassName == nil ||
		*template.Spec.RuntimeClassName != "runc" {
		t.Fatalf("pod scheduling options mismatch: %#v", template.Spec)
	}
	if template.Spec.SecurityContext == nil || template.Spec.SecurityContext.RunAsNonRoot == nil || !*template.Spec.SecurityContext.RunAsNonRoot {
		t.Fatalf("pod security context missing: %#v", template.Spec.SecurityContext)
	}
	if len(template.Spec.Containers) != 2 || template.Spec.Containers[0].Name != "pgbouncer" || template.Spec.Containers[1].Name != "sidecar" {
		t.Fatalf("containers mismatch: %#v", template.Spec.Containers)
	}
	main := template.Spec.Containers[0]
	if main.SecurityContext == nil || main.SecurityContext.ReadOnlyRootFilesystem == nil || !*main.SecurityContext.ReadOnlyRootFilesystem {
		t.Fatalf("container security context missing: %#v", main.SecurityContext)
	}
	if main.ReadinessProbe == nil || main.ReadinessProbe.Exec == nil || main.LivenessProbe == nil || main.LivenessProbe.Exec == nil {
		t.Fatalf("custom probes missing: readiness=%#v liveness=%#v", main.ReadinessProbe, main.LivenessProbe)
	}
	if !hasVolume(template.Spec.Volumes, "extra") || !hasVolume(template.Spec.Volumes, "config") || !hasVolumeMount(main.VolumeMounts, "extra") || !hasVolumeMount(main.VolumeMounts, "auth-file") {
		t.Fatalf("volumes or mounts missing: volumes=%#v mounts=%#v", template.Spec.Volumes, main.VolumeMounts)
	}
}

func hasVolume(volumes []corev1.Volume, name string) bool {
	for _, volume := range volumes {
		if volume.Name == name {
			return true
		}
	}
	return false
}

func hasVolumeMount(mounts []corev1.VolumeMount, name string) bool {
	for _, mount := range mounts {
		if mount.Name == name {
			return true
		}
	}
	return false
}

func volumeMountByName(mounts []corev1.VolumeMount, name string) (corev1.VolumeMount, bool) {
	for _, mount := range mounts {
		if mount.Name == name {
			return mount, true
		}
	}
	return corev1.VolumeMount{}, false
}

func TestWorkloadOverridesLayerAcrossWriterReaderInstance(t *testing.T) {
	owner := &v1alpha1.PgBouncerAurora{}
	owner.Name = "sample"
	owner.Spec.PgBouncer.NodeSelector = map[string]string{"pool": "common"}
	writerReplicas := int32(3)
	owner.Spec.PgBouncer.Writer.Replicas = &writerReplicas
	owner.Spec.PgBouncer.Reader.NodeSelector = map[string]string{"role": "reader"}
	owner.Spec.PgBouncer.Reader.InstanceOverrides = []v1alpha1.InstanceOverrideSpec{{
		Name:                  "db-2",
		PgBouncerWorkloadSpec: v1alpha1.PgBouncerWorkloadSpec{NodeSelector: map[string]string{"instance": "db-2"}},
	}}

	// Writer takes its replicas override but inherits the common nodeSelector.
	wd := WriterDeployment(owner, "agent:img", AgentConfigurationHash(owner, "agent:img", WriterName(owner)))
	if wd.Spec.Replicas == nil || *wd.Spec.Replicas != 3 {
		t.Fatalf("writer.replicas override should apply: %#v", wd.Spec.Replicas)
	}
	if wd.Spec.Template.Spec.NodeSelector["pool"] != "common" {
		t.Fatalf("writer should inherit common nodeSelector: %v", wd.Spec.Template.Spec.NodeSelector)
	}

	// A plain reader merges common + reader nodeSelector.
	rd := InstanceDeployment(InstanceRenderInput{Owner: owner, Instance: domain.InstancePlan{
		InstanceObservation: domain.InstanceObservation{Name: "db-1", Role: domain.RoleReader}, Replicas: 1}})
	if ns := rd.Spec.Template.Spec.NodeSelector; ns["pool"] != "common" || ns["role"] != "reader" {
		t.Fatalf("reader nodeSelector should merge common+reader: %v", ns)
	}

	// The overridden reader merges all three layers, most-specific last.
	rd2 := InstanceDeployment(InstanceRenderInput{Owner: owner, Instance: domain.InstancePlan{
		InstanceObservation: domain.InstanceObservation{Name: "db-2", Role: domain.RoleReader}, Replicas: 1}})
	if ns := rd2.Spec.Template.Spec.NodeSelector; ns["pool"] != "common" || ns["role"] != "reader" || ns["instance"] != "db-2" {
		t.Fatalf("db-2 nodeSelector should merge common+reader+instance: %v", ns)
	}
}

func TestAgentConfigurationHashIsRecordedSeparatelyFromPgBouncerConfig(t *testing.T) {
	owner := &v1alpha1.PgBouncerAurora{}
	owner.Name = "sample"
	instance := domain.InstancePlan{InstanceObservation: domain.InstanceObservation{Name: "db-1"}, Replicas: 1}
	name := InstanceResourceName(owner.Name, instance.Name)
	hash := AgentConfigurationHash(owner, "agent:new", name)

	deployment := ReaderAgentDeployment(InstanceRenderInput{Owner: owner, Instance: instance}, "agent:new", hash)
	if got := deployment.Annotations[AnnotationAgentConfigHash]; got != hash {
		t.Fatalf("deployment agent hash = %q, want %q", got, hash)
	}
	if got := deployment.Spec.Template.Annotations[AnnotationAgentConfigHash]; got != hash {
		t.Fatalf("template agent hash = %q, want %q", got, hash)
	}
	if _, found := deployment.Spec.Template.Annotations[AnnotationConfigHash]; found {
		t.Fatalf("PgBouncer config hash must not trigger agent-managed rollout: %#v", deployment.Spec.Template.Annotations)
	}
}

func TestAgentConfigurationHashIncludesSecretVolumeSources(t *testing.T) {
	owner := &v1alpha1.PgBouncerAurora{}
	owner.Name = "sample"
	owner.Spec.Secrets.Manager = "manager-a"
	owner.Spec.Secrets.User = "user-a"

	base := AgentConfigurationHash(owner, "agent:image", WriterName(owner))
	owner.Spec.Secrets.Manager = "manager-b"
	managerChanged := AgentConfigurationHash(owner, "agent:image", WriterName(owner))
	if managerChanged == base {
		t.Fatal("manager Secret volume source must change the agent configuration hash")
	}

	owner.Spec.Secrets.Manager = "manager-a"
	owner.Spec.Secrets.User = "user-b"
	userChanged := AgentConfigurationHash(owner, "agent:image", WriterName(owner))
	if userChanged == base {
		t.Fatal("user Secret volume source must change the agent configuration hash")
	}
}

func TestPreserveAgentConfigurationKeepsLiveTemplate(t *testing.T) {
	owner := &v1alpha1.PgBouncerAurora{}
	owner.Name = "sample"
	instance := domain.InstancePlan{InstanceObservation: domain.InstanceObservation{Name: "db-1"}, Replicas: 1}
	name := InstanceResourceName(owner.Name, instance.Name)
	oldHash := AgentConfigurationHash(owner, "agent:old", name)
	newHash := AgentConfigurationHash(owner, "agent:new", name)
	existing := ReaderAgentDeployment(InstanceRenderInput{Owner: owner, Instance: instance}, "agent:old", oldHash)
	desired := ReaderAgentDeployment(InstanceRenderInput{Owner: owner, Instance: instance}, "agent:new", newHash)

	PreserveAgentConfiguration(desired, existing)
	if got := AgentContainerImage(desired); got != "agent:old" {
		t.Fatalf("preserved agent image = %q, want agent:old", got)
	}
	if got := desired.Spec.Template.Annotations[AnnotationAgentConfigHash]; got != oldHash {
		t.Fatalf("preserved template hash = %q, want %q", got, oldHash)
	}
	if got := desired.Annotations[AnnotationAgentConfigHash]; got != oldHash {
		t.Fatalf("preserved deployment hash = %q, want %q", got, oldHash)
	}
}

func TestApplyAgentConfigurationDoesNotDuplicateVolumes(t *testing.T) {
	owner := &v1alpha1.PgBouncerAurora{}
	owner.Name = "sample"
	instance := domain.InstancePlan{InstanceObservation: domain.InstanceObservation{Name: "db-1"}, Replicas: 1}
	deployment := ReaderAgentDeployment(InstanceRenderInput{Owner: owner, Instance: instance}, "agent:old", "old-hash")
	ApplyAgentConfiguration(deployment, owner, "agent:new", InstanceResourceName(owner.Name, instance.Name), "new-hash")

	seen := make(map[string]struct{}, len(deployment.Spec.Template.Spec.Volumes))
	for _, volume := range deployment.Spec.Template.Spec.Volumes {
		if _, found := seen[volume.Name]; found {
			t.Fatalf("duplicate volume name %q in rendered deployment", volume.Name)
		}
		seen[volume.Name] = struct{}{}
	}
	if got := AgentContainerImage(deployment); got != "agent:new" {
		t.Fatalf("updated agent image = %q, want agent:new", got)
	}
}
