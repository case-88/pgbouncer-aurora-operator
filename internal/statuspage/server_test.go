package statuspage

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	discoveryv1 "k8s.io/api/discovery/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	utilruntime "k8s.io/apimachinery/pkg/util/runtime"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	v1alpha1 "github.com/case-88/pgbouncer-aurora-operator/api/v1alpha1"
	"github.com/case-88/pgbouncer-aurora-operator/internal/render"
)

func TestRefreshBuildsSnapshotFromCRStatus(t *testing.T) {
	scheme := testScheme()
	now := metav1.Now()
	ready := statusResource("ready", "Ready")
	ready.Status.LastDiscoveryTime = &now
	ready.Status.LastMonitorTime = &now
	ready.Status.LastAppliedTime = &now
	ready.Status.OperatorClaim = v1alpha1.OperatorClaimStatus{OperatorID: "db/operator", LeaseName: "pgba-claim-ready", LastClaimTime: &now}
	ready.Status.LastAppliedMembership = v1alpha1.MembershipStatus{Writer: []string{"ready-w"}, Reader: []string{"ready-r"}}
	ready.Status.ServiceSummary.Writer.Members = 1
	ready.Status.ServiceSummary.Reader.Members = 1
	ready.Status.Instances = []v1alpha1.InstanceStatus{{InstanceName: "ready-w", Role: v1alpha1.RoleWriter, Healthy: true, ReadyReplicas: 1, DesiredReplicas: 1, Reason: "healthy"}}
	ready.Status.Conditions = []metav1.Condition{
		{Type: "Reconciled", Status: metav1.ConditionTrue, Reason: "Applied"},
		{Type: "Degraded", Status: metav1.ConditionFalse, Reason: "Healthy"},
	}
	degraded := statusResource("degraded", "Degraded")
	degraded.Status.ServiceSummary.Writer.Members = 1
	degraded.Status.ServiceSummary.Reader.Members = 1
	degraded.Status.ServiceSummary.Reader.FallbackFromWriter = true
	degraded.Status.ConsecutiveDiscoveryFailures = 2
	degraded.Status.Conditions = []metav1.Condition{
		{Type: "Degraded", Status: metav1.ConditionTrue, Reason: "MonitorFailed"},
	}
	readyDeployment := statusDeployment("ready-ready-w", "ready", "ready-w")
	readyService := statusService("ready-writer", "ready", string(v1alpha1.RoleWriter))
	readyEndpointSlice := statusEndpointSlice("ready-writer-abc", "ready-writer", 1, 2)
	ignored := statusResource("ignored", "Ready")
	client := fake.NewClientBuilder().WithScheme(scheme).WithObjects(ready, degraded, ignored, readyDeployment, readyService, readyEndpointSlice).Build()
	server := NewServer(Options{Reader: client, Namespace: "db-pgbouncer", WatchName: "*", RefreshMinInterval: time.Second})

	if err := server.Refresh(context.Background()); err != nil {
		t.Fatalf("refresh failed: %v", err)
	}
	snapshot := server.Snapshot()
	if snapshot.RefreshMinIntervalSeconds != int64(HardRefreshMinInterval.Seconds()) {
		t.Fatalf("refresh min interval should be clamped: %d", snapshot.RefreshMinIntervalSeconds)
	}
	if snapshot.RecentWindowSeconds != int64(DefaultRecentWindow.Seconds()) {
		t.Fatalf("recent window should use default: %d", snapshot.RecentWindowSeconds)
	}
	if snapshot.Summary.Clusters != 3 || snapshot.Summary.Writers != 2 || snapshot.Summary.Readers != 2 {
		t.Fatalf("summary mismatch: %#v", snapshot.Summary)
	}
	if snapshot.Summary.Degraded != 1 || snapshot.Summary.ReaderFallbacks != 1 || snapshot.Summary.DiscoveryFailureStreak != 2 {
		t.Fatalf("summary health mismatch: %#v", snapshot.Summary)
	}
	if snapshot.Resources[0].Name != "degraded" || snapshot.Resources[0].State != "Degraded" {
		t.Fatalf("resources should be sorted with state: %#v", snapshot.Resources)
	}
	var readyStatus *ResourceStatus
	for i := range snapshot.Resources {
		if snapshot.Resources[i].Name == "ready" {
			readyStatus = &snapshot.Resources[i]
			break
		}
	}
	if readyStatus == nil {
		t.Fatalf("ready resource missing from snapshot: %#v", snapshot.Resources)
	}
	if readyStatus.OperatorClaim.OperatorID != "db/operator" || readyStatus.OperatorClaim.LeaseName != "pgba-claim-ready" || readyStatus.OperatorClaim.LastClaimTime == nil {
		t.Fatalf("operator claim missing from snapshot: %#v", readyStatus.OperatorClaim)
	}
	if len(readyStatus.Kubernetes.Deployments) != 1 ||
		readyStatus.Kubernetes.Deployments[0].Name != "ready-ready-w" ||
		readyStatus.Kubernetes.Deployments[0].ReadyReplicas != 1 {
		t.Fatalf("deployment status missing from snapshot: %#v", readyStatus.Kubernetes.Deployments)
	}
	if len(readyStatus.Kubernetes.Services) != 1 ||
		readyStatus.Kubernetes.Services[0].Name != "ready-writer" ||
		readyStatus.Kubernetes.Services[0].Selector[render.LabelTraffic] != render.TrafficTrueValue {
		t.Fatalf("service status missing from snapshot: %#v", readyStatus.Kubernetes.Services)
	}
	if len(readyStatus.Kubernetes.EndpointSlices) != 1 ||
		readyStatus.Kubernetes.EndpointSlices[0].Ready != 1 ||
		readyStatus.Kubernetes.EndpointSlices[0].Endpoints != 2 {
		t.Fatalf("endpoint slice status missing from snapshot: %#v", readyStatus.Kubernetes.EndpointSlices)
	}
}

func TestRefreshHonorsWatchName(t *testing.T) {
	client := fake.NewClientBuilder().WithScheme(testScheme()).
		WithObjects(statusResource("target", "Ready"), statusResource("other", "Ready")).
		Build()
	server := NewServer(Options{Reader: client, Namespace: "db-pgbouncer", WatchName: "target,missing", RefreshMinInterval: 30 * time.Second})
	if err := server.Refresh(context.Background()); err != nil {
		t.Fatalf("refresh failed: %v", err)
	}
	snapshot := server.Snapshot()
	if len(snapshot.Resources) != 1 || snapshot.Resources[0].Name != "target" {
		t.Fatalf("watch name filter failed: %#v", snapshot.Resources)
	}
}

func TestHandlersServeHTMLAndJSON(t *testing.T) {
	server := NewServer(Options{RefreshMinInterval: 30 * time.Second})
	htmlRecorder := httptest.NewRecorder()
	server.HTMLHandler().ServeHTTP(htmlRecorder, httptest.NewRequest(http.MethodGet, "/status", nil))
	if htmlRecorder.Code != http.StatusOK || !strings.Contains(htmlRecorder.Body.String(), "PgBouncer Aurora Operator Status") {
		t.Fatalf("html response mismatch: code=%d body=%s", htmlRecorder.Code, htmlRecorder.Body.String())
	}

	jsonRecorder := httptest.NewRecorder()
	server.JSONHandler().ServeHTTP(jsonRecorder, httptest.NewRequest(http.MethodGet, "/status.json", nil))
	if jsonRecorder.Code != http.StatusOK {
		t.Fatalf("json response code = %d", jsonRecorder.Code)
	}
	var snapshot Snapshot
	if err := json.Unmarshal(jsonRecorder.Body.Bytes(), &snapshot); err != nil {
		t.Fatalf("json response invalid: %v", err)
	}
	if snapshot.RefreshMinIntervalSeconds != 30 {
		t.Fatalf("snapshot refresh interval = %d", snapshot.RefreshMinIntervalSeconds)
	}
	if snapshot.RecentWindowSeconds != int64(DefaultRecentWindow.Seconds()) {
		t.Fatalf("snapshot recent window = %d", snapshot.RecentWindowSeconds)
	}
}

func TestClampRecentWindow(t *testing.T) {
	for _, tc := range []struct {
		name  string
		value time.Duration
		want  time.Duration
	}{
		{name: "default", value: 0, want: DefaultRecentWindow},
		{name: "minimum", value: time.Second, want: MinRecentWindow},
		{name: "preserve", value: 15 * time.Minute, want: 15 * time.Minute},
		{name: "maximum", value: 48 * time.Hour, want: MaxRecentWindow},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if got := ClampRecentWindow(tc.value); got != tc.want {
				t.Fatalf("ClampRecentWindow(%s) = %s, want %s", tc.value, got, tc.want)
			}
		})
	}
}

func statusResource(name string, state string) *v1alpha1.PgBouncerAurora {
	resource := &v1alpha1.PgBouncerAurora{
		ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: "db-pgbouncer", Generation: 1},
	}
	resource.Status.ObservedGeneration = 1
	if state == "Degraded" {
		resource.Status.Conditions = []metav1.Condition{{Type: "Degraded", Status: metav1.ConditionTrue, Reason: "Test"}}
	}
	return resource
}

func statusDeployment(name string, cluster string, instance string) *appsv1.Deployment {
	replicas := int32(2)
	return &appsv1.Deployment{
		ObjectMeta: metav1.ObjectMeta{
			Name:      name,
			Namespace: "db-pgbouncer",
			Labels: map[string]string{
				render.LabelManagedBy: render.ManagedByValue,
				render.LabelCluster:   render.ClusterLabelValue(cluster),
				render.LabelInstance:  instance,
			},
			Generation: 3,
		},
		Spec: appsv1.DeploymentSpec{
			Replicas: &replicas,
			Template: corev1.PodTemplateSpec{ObjectMeta: metav1.ObjectMeta{Labels: map[string]string{
				render.LabelRole:    string(v1alpha1.RoleWriter),
				render.LabelTraffic: render.TrafficTrueValue,
			}}},
		},
		Status: appsv1.DeploymentStatus{
			ObservedGeneration: 3,
			ReadyReplicas:      1,
			UpdatedReplicas:    2,
			AvailableReplicas:  1,
		},
	}
}

func statusService(name string, cluster string, role string) *corev1.Service {
	return &corev1.Service{
		ObjectMeta: metav1.ObjectMeta{
			Name:      name,
			Namespace: "db-pgbouncer",
			Labels: map[string]string{
				render.LabelManagedBy:   render.ManagedByValue,
				render.LabelCluster:     render.ClusterLabelValue(cluster),
				render.LabelServiceRole: role,
			},
		},
		Spec: corev1.ServiceSpec{
			Type: corev1.ServiceTypeClusterIP,
			Selector: map[string]string{
				render.LabelManagedBy: render.ManagedByValue,
				render.LabelCluster:   render.ClusterLabelValue(cluster),
				render.LabelWriter:    "true",
				render.LabelTraffic:   render.TrafficTrueValue,
			},
		},
	}
}

func statusEndpointSlice(name string, service string, ready int, total int) *discoveryv1.EndpointSlice {
	endpoints := make([]discoveryv1.Endpoint, 0, total)
	for i := 0; i < total; i++ {
		isReady := i < ready
		endpoints = append(endpoints, discoveryv1.Endpoint{Conditions: discoveryv1.EndpointConditions{Ready: &isReady}})
	}
	return &discoveryv1.EndpointSlice{
		ObjectMeta: metav1.ObjectMeta{
			Name:      name,
			Namespace: "db-pgbouncer",
			Labels:    map[string]string{discoveryv1.LabelServiceName: service},
		},
		Endpoints: endpoints,
	}
}

func testScheme() *runtime.Scheme {
	scheme := runtime.NewScheme()
	utilruntime.Must(clientgoscheme.AddToScheme(scheme))
	utilruntime.Must(v1alpha1.AddToScheme(scheme))
	return scheme
}
