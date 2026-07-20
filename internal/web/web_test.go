// Tests for the read-only CR status page.
package web

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	v1alpha1 "github.com/case-88/pgbouncer-aurora-operator/api/v1alpha1"
)

func TestRefreshReadsOnlyCRStatusAndHonorsWatchNames(t *testing.T) {
	now := time.Date(2026, time.July, 13, 10, 20, 30, 0, time.UTC)
	reader := &recordingReader{Reader: fakeClient(t, statusResource("alpha"), statusResource("other"))}
	server := NewServer(Options{
		Reader:     reader,
		WatchNames: []string{"alpha"},
		Now:        func() time.Time { return now },
	})

	if err := server.Refresh(context.Background()); err != nil {
		t.Fatalf("Refresh() error = %v", err)
	}
	snapshot := server.Snapshot()
	if len(reader.lists) != 1 {
		t.Fatalf("List calls = %d, want one CR status list", len(reader.lists))
	}
	if _, ok := reader.lists[0].(*v1alpha1.PgBouncerAuroraList); !ok {
		t.Fatalf("Refresh listed %T, want only *PgBouncerAuroraList", reader.lists[0])
	}
	if snapshot.RefreshedAt != now || snapshot.GeneratedAt != now {
		t.Fatalf("snapshot timestamp = refreshed %s generated %s, want %s", snapshot.RefreshedAt, snapshot.GeneratedAt, now)
	}
	if len(snapshot.Resources) != 1 || snapshot.Resources[0].Name != "alpha" {
		t.Fatalf("resources = %#v, want only alpha", snapshot.Resources)
	}
	resource := snapshot.Resources[0]
	if resource.Status.Topology.Writer != "db-1" || len(resource.Status.Topology.Readers) != 2 {
		t.Fatalf("topology projection lost: %#v", resource.Status.Topology)
	}
	if resource.Status.RDS.Instances["db-1"].DBI != "dbi-writer" {
		t.Fatalf("RDS cache projection lost: %#v", resource.Status.RDS)
	}
	if len(resource.Status.RDS.BlueGreen.TargetMembers) != 2 ||
		resource.Status.BlueGreen.TargetDiscovery == nil ||
		resource.Status.BlueGreen.StartSnapshot == nil ||
		resource.Status.BlueGreen.Coordinates == nil ||
		len(resource.Status.BlueGreen.Coordinates.Members) != 2 {
		t.Fatalf("Blue/Green source separation was not preserved: %#v", resource.Status.BlueGreen)
	}
	if snapshot.Summary != (Summary{Clusters: 1, Transitions: 1, Fallbacks: 1, Attention: 1}) {
		t.Fatalf("summary = %#v", snapshot.Summary)
	}
}

func TestRefreshRetainsLastGoodSnapshotOnReadError(t *testing.T) {
	now := time.Date(2026, time.July, 13, 10, 20, 30, 0, time.UTC)
	server := NewServer(Options{
		Reader: fakeClient(t, statusResource("alpha")),
		Now:    func() time.Time { return now },
	})
	if err := server.Refresh(context.Background()); err != nil {
		t.Fatalf("initial Refresh() error = %v", err)
	}
	before := server.Snapshot()

	now = now.Add(time.Minute)
	wantErr := errors.New("cache unavailable")
	server.reader = failingReader{err: wantErr}
	if err := server.Refresh(context.Background()); !errors.Is(err, wantErr) {
		t.Fatalf("Refresh() error = %v, want %v", err, wantErr)
	}
	after := server.Snapshot()
	if len(after.Resources) != 1 || after.Resources[0].Name != "alpha" {
		t.Fatalf("last known-good resources were not retained: %#v", after.Resources)
	}
	if after.RefreshedAt != before.RefreshedAt {
		t.Fatalf("failed refresh changed last successful time: %s -> %s", before.RefreshedAt, after.RefreshedAt)
	}
	if after.GeneratedAt != now || after.Error != wantErr.Error() {
		t.Fatalf("failure snapshot = %#v", after)
	}
}

func TestHandlersServeStaticHTMLAndSnapshotJSON(t *testing.T) {
	server := NewServer(Options{Reader: fakeClient(t, statusResource("alpha"))})
	if err := server.Refresh(context.Background()); err != nil {
		t.Fatalf("Refresh() error = %v", err)
	}
	if server.NeedLeaderElection() {
		t.Fatal("status page must remain available on non-leader manager Pods")
	}
	handlers := server.ExtraHandlers()
	if len(handlers) != 3 || handlers[StatusPath] == nil || handlers[StatusPath+"/"] == nil || handlers[StatusJSONPath] == nil {
		t.Fatalf("extra handlers = %#v", handlers)
	}

	html := httptest.NewRecorder()
	server.HTMLHandler().ServeHTTP(html, httptest.NewRequest(http.MethodGet, StatusPath, nil))
	if html.Code != http.StatusOK || !strings.Contains(html.Body.String(), "PgBouncer Aurora Status") {
		t.Fatalf("HTML response = code %d body %q", html.Code, html.Body.String())
	}
	for _, label := range []string{
		"RDS Blue/Green inventory (AWS, slow)",
		"Target SQL topology (fast)",
		"Monitor coordinates",
		"Start snapshot",
		"Confirmed at",
		"Target SQL observed",
		"Metadata function observed",
		"Source SQL observed",
	} {
		if !strings.Contains(html.Body.String(), label) {
			t.Fatalf("status page must expose %q as a distinct source or checkpoint", label)
		}
	}
	if strings.Contains(html.Body.String(), "Completion observed") {
		t.Fatal("metadata function observation must not be labeled as completion evidence")
	}
	if !strings.Contains(html.Body.String(), "object(blueGreen.coordinates).members") ||
		strings.Contains(html.Body.String(), "renderMonitorCoordinates(blueGreen.targetCoordinates)") {
		t.Fatal("monitor table must consume the current coordinate state, not the compatibility projection")
	}
	detailAt := strings.Index(html.Body.String(), "function renderDetail()")
	if detailAt < 0 {
		t.Fatal("renderDetail is missing from status page")
	}
	detailScript := html.Body.String()[detailAt:]
	assertTextOrder(t, detailScript,
		"Scenario records",
		"renderTargetSQLTopology(blueGreen.targetDiscovery)",
		"renderMonitorCoordinates(status)",
		"renderBlueGreenControl(status)",
		"renderBlueGreenInventory(object(object(status.rds).blueGreen))",
		"renderRDS(status.rds, status.rdsObservation)",
	)

	jsonResponse := httptest.NewRecorder()
	server.JSONHandler().ServeHTTP(jsonResponse, httptest.NewRequest(http.MethodGet, StatusJSONPath, nil))
	if jsonResponse.Code != http.StatusOK {
		t.Fatalf("JSON response code = %d", jsonResponse.Code)
	}
	var snapshot Snapshot
	if err := json.Unmarshal(jsonResponse.Body.Bytes(), &snapshot); err != nil {
		t.Fatalf("decode JSON snapshot: %v", err)
	}
	if len(snapshot.Resources) != 1 || snapshot.Resources[0].Name != "alpha" {
		t.Fatalf("JSON resources = %#v", snapshot.Resources)
	}

	post := httptest.NewRecorder()
	server.JSONHandler().ServeHTTP(post, httptest.NewRequest(http.MethodPost, StatusJSONPath, nil))
	if post.Code != http.StatusMethodNotAllowed {
		t.Fatalf("POST status code = %d, want %d", post.Code, http.StatusMethodNotAllowed)
	}
}

func assertTextOrder(t *testing.T, text string, values ...string) {
	t.Helper()
	previous := -1
	for _, value := range values {
		index := strings.Index(text, value)
		if index < 0 {
			t.Fatalf("%q is missing from rendered page", value)
		}
		if index <= previous {
			t.Fatalf("%q appears out of order", value)
		}
		previous = index
	}
}

type recordingReader struct {
	client.Reader
	lists []client.ObjectList
}

func (r *recordingReader) List(ctx context.Context, list client.ObjectList, options ...client.ListOption) error {
	r.lists = append(r.lists, list)
	return r.Reader.List(ctx, list, options...)
}

type failingReader struct {
	err error
}

func (r failingReader) Get(context.Context, client.ObjectKey, client.Object, ...client.GetOption) error {
	return r.err
}

func (r failingReader) List(context.Context, client.ObjectList, ...client.ListOption) error {
	return r.err
}

func fakeClient(t *testing.T, objects ...client.Object) client.Client {
	t.Helper()
	scheme := runtime.NewScheme()
	if err := v1alpha1.AddToScheme(scheme); err != nil {
		t.Fatalf("AddToScheme: %v", err)
	}
	return fake.NewClientBuilder().WithScheme(scheme).WithObjects(objects...).Build()
}

func statusResource(name string) *v1alpha1.PgBouncerAurora {
	now := metav1.NewTime(time.Date(2026, time.July, 13, 10, 0, 0, 0, time.UTC))
	return &v1alpha1.PgBouncerAurora{
		ObjectMeta: metav1.ObjectMeta{Namespace: "db-pgbouncer", Name: name, Generation: 7},
		Status: v1alpha1.PgBouncerAuroraStatus{
			ObservedGeneration: 7,
			Topology: v1alpha1.TopologyStatus{
				Confidence: "Confirmed",
				Writer:     "db-1",
				Readers:    []string{"db-0", "db-2"},
				LastDiscovery: v1alpha1.DiscoveryStatus{
					Writer: "db-1", Readers: []string{"db-0", "db-2"}, ObservedAt: &now,
				},
			},
			Desired: v1alpha1.RolePairStatus{
				Writer: v1alpha1.RoleDesiredStatus{Generation: 9, Hosts: []string{"db-1.example:5432"}},
				Reader: v1alpha1.RoleDesiredStatus{Generation: 10, Hosts: []string{"db-0.example:5432", "db-2.example:5432"}},
			},
			Applied: v1alpha1.AppliedPairStatus{
				Writer: v1alpha1.RoleAppliedStatus{ReadyPods: 2, AcknowledgedPods: 2},
				Reader: v1alpha1.RoleAppliedStatus{ReadyPods: 2, AcknowledgedPods: 2},
			},
			Transition: v1alpha1.TransitionStatus{
				Scenario: v1alpha1.TransitionFailover,
				Phase:    string(v1alpha1.FailoverSettling),
				Since:    &now,
				Reason:   "writer changed",
			},
			Fallback: v1alpha1.FallbackStatus{Phase: v1alpha1.FallbackActive, TargetWriter: "db-1"},
			BlueGreen: v1alpha1.BlueGreenStatus{
				Phase:                v1alpha1.BlueGreenCompleted,
				DeploymentIdentifier: "bgd-test-1",
				ConfirmedAt:          &now,
				StartSnapshot: &v1alpha1.BlueGreenStartSnapshotStatus{
					DeploymentIdentifier: "bgd-test-1", State: v1alpha1.BlueGreenSnapshotFrozen,
					ObservedAt: &now, FrozenAt: &now,
					Lanes: []v1alpha1.BlueGreenLaneSnapshotStatus{
						{Lane: v1alpha1.BlueGreenLaneSource, Complete: true, ObservedAt: &now},
						{Lane: v1alpha1.BlueGreenLaneTarget, Complete: true, ObservedAt: &now},
					},
				},
				MetadataFunc: &v1alpha1.BlueGreenMetadataFuncStatus{
					State: v1alpha1.BlueGreenMetadataFuncCompleted, RawStatus: "SWITCHOVER_COMPLETED", ObservedAt: &now,
				},
				TargetDiscovery: &v1alpha1.BlueGreenTargetDiscoveryStatus{
					DeploymentIdentifier: "bgd-test-1", Writer: "g-1", Readers: []string{"g-0"},
					Endpoints: map[string]string{"g-0": "g-0.example", "g-1": "g-1.example"}, Port: 5432, ObservedAt: &now,
				},
				Coordinates: &v1alpha1.BlueGreenCoordinateSetStatus{Members: []v1alpha1.BlueGreenMemberCoordinateStatus{
					{DeploymentIdentifier: "bgd-test-1", Lane: v1alpha1.BlueGreenLaneTarget, ObservedLabel: "g-0", Endpoint: "g-0.example", Address: "192.0.2.10", Port: 5432, ActiveCoordinate: "192.0.2.10", CoordinatePhase: v1alpha1.BlueGreenCoordinateIPVerified, Reachable: true, ObservedAt: &now, MemberHealth: v1alpha1.InstanceHealthStatus{Phase: v1alpha1.HealthHealthy}},
					{DeploymentIdentifier: "bgd-test-1", Lane: v1alpha1.BlueGreenLaneTarget, ObservedLabel: "g-1", Endpoint: "g-1.example", Address: "192.0.2.11", Port: 5432, ActiveCoordinate: "192.0.2.11", CoordinatePhase: v1alpha1.BlueGreenCoordinateIPVerified, Reachable: true, ObservedAt: &now, MemberHealth: v1alpha1.InstanceHealthStatus{Phase: v1alpha1.HealthHealthy}},
				}},
			},
			RDSObservation: v1alpha1.RDSOutcomeStatus{Outcome: "Success", ObservedAt: &now},
			RDS: v1alpha1.RDSCacheStatus{
				ClusterWriter: "db-1",
				RefreshedAt:   &now,
				Instances: map[string]v1alpha1.RDSInstanceStatus{
					"db-1": {Status: "available", Endpoint: "db-1.example", Port: 5432, AZ: "ap-northeast-2a", DBI: "dbi-writer"},
				},
				BlueGreen: v1alpha1.RDSCacheBlueGreenStatus{
					DeploymentIdentifier: "bgd-test-1", TargetClusterIdentifier: "green-cluster",
					TargetWriterEndpoint: "green-cluster.cluster.example", TargetReaderEndpoint: "green-cluster.cluster-ro.example",
					TargetPort: 5432, Exists: true, Status: "SWITCHOVER_COMPLETED", TargetWriter: "g-1",
					Relations: []v1alpha1.BlueGreenRelationStatus{{SourceMember: "db-1", TargetMember: "g-1", Status: "AVAILABLE"}},
					TargetMembers: []v1alpha1.RDSBlueGreenTargetMember{
						{Name: "g-0", Status: "available", Endpoint: "g-0.example", Port: 5432, AZ: "ap-northeast-2a", DBI: "dbi-g0"},
						{Name: "g-1", Status: "available", Endpoint: "g-1.example", Port: 5432, AZ: "ap-northeast-2c", DBI: "dbi-g1", Writer: true},
					},
				},
			},
			AgentUpgrade: v1alpha1.AgentUpgradeStatus{
				Policy:      v1alpha1.AgentUpgradeSmart,
				Phase:       v1alpha1.AgentUpgradePhaseComplete,
				TargetImage: "example/agent:1.2.3",
			},
			Conditions: []metav1.Condition{{
				Type:               string(v1alpha1.ConditionEvidenceConflict),
				Status:             metav1.ConditionTrue,
				Reason:             "TestConflict",
				LastTransitionTime: now,
			}},
		},
	}
}
