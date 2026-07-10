package statuspage

import (
	"context"
	"encoding/json"
	"net/http"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/go-logr/logr"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	discoveryv1 "k8s.io/api/discovery/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	v1alpha1 "github.com/case-88/pgbouncer-aurora-operator/api/v1alpha1"
	"github.com/case-88/pgbouncer-aurora-operator/internal/domain"
	"github.com/case-88/pgbouncer-aurora-operator/internal/logging"
	"github.com/case-88/pgbouncer-aurora-operator/internal/render"
)

const (
	DefaultRefreshMinInterval = 5 * time.Second
	HardRefreshMinInterval    = 5 * time.Second
	DefaultRecentWindow       = time.Minute
	MinRecentWindow           = time.Minute
	MaxRecentWindow           = 24 * time.Hour
)

type Options struct {
	Reader             client.Reader
	Namespace          string
	WatchName          string
	RefreshMinInterval time.Duration
	RecentWindow       time.Duration
	Log                logr.Logger
}

type Server struct {
	reader             client.Reader
	namespace          string
	watchName          string
	refreshMinInterval time.Duration
	recentWindow       time.Duration
	log                logr.Logger

	mu       sync.RWMutex
	snapshot Snapshot
}

type Snapshot struct {
	GeneratedAt               time.Time        `json:"generatedAt"`
	Namespace                 string           `json:"namespace"`
	WatchName                 string           `json:"watchName"`
	RefreshMinIntervalSeconds int64            `json:"refreshMinIntervalSeconds"`
	RecentWindowSeconds       int64            `json:"recentWindowSeconds"`
	Summary                   Summary          `json:"summary"`
	Resources                 []ResourceStatus `json:"resources"`
	Error                     string           `json:"error,omitempty"`
}

type Summary struct {
	Clusters               int `json:"clusters"`
	Writers                int `json:"writers"`
	Readers                int `json:"readers"`
	Degraded               int `json:"degraded"`
	Frozen                 int `json:"frozen"`
	ReaderFallbacks        int `json:"readerFallbacks"`
	DiscoveryFailureStreak int `json:"discoveryFailureStreak"`
}

type ResourceStatus struct {
	Namespace                    string                           `json:"namespace"`
	Name                         string                           `json:"name"`
	State                        string                           `json:"state"`
	Generation                   int64                            `json:"generation"`
	ObservedGeneration           int64                            `json:"observedGeneration"`
	TopologyHash                 string                           `json:"topologyHash,omitempty"`
	MembershipHash               string                           `json:"membershipHash,omitempty"`
	ConsecutiveDiscoveryFailures int32                            `json:"consecutiveDiscoveryFailures,omitempty"`
	LastDiscoveryTime            *metav1.Time                     `json:"lastDiscoveryTime,omitempty"`
	LastMonitorTime              *metav1.Time                     `json:"lastMonitorTime,omitempty"`
	LastAppliedTime              *metav1.Time                     `json:"lastAppliedTime,omitempty"`
	OperatorClaim                v1alpha1.OperatorClaimStatus     `json:"operatorClaim,omitempty"`
	LastKnownTopology            v1alpha1.TopologyStatus          `json:"lastKnownTopology,omitempty"`
	LastAppliedMembership        v1alpha1.MembershipStatus        `json:"lastAppliedMembership,omitempty"`
	ServiceSummary               v1alpha1.ServiceSummaryStatus    `json:"serviceSummary,omitempty"`
	Kubernetes                   KubernetesResourceStatus         `json:"kubernetes,omitempty"`
	MissingInstances             []v1alpha1.MissingInstanceStatus `json:"missingInstances,omitempty"`
	Instances                    []v1alpha1.InstanceStatus        `json:"instances,omitempty"`
	Conditions                   []metav1.Condition               `json:"conditions,omitempty"`
}

type KubernetesResourceStatus struct {
	Deployments    []DeploymentStatus    `json:"deployments,omitempty"`
	Services       []ServiceStatus       `json:"services,omitempty"`
	EndpointSlices []EndpointSliceStatus `json:"endpointSlices,omitempty"`
	Error          string                `json:"error,omitempty"`
}

type DeploymentStatus struct {
	Name              string `json:"name"`
	Instance          string `json:"instance,omitempty"`
	Role              string `json:"role,omitempty"`
	Traffic           string `json:"traffic,omitempty"`
	DesiredReplicas   int32  `json:"desiredReplicas"`
	ReadyReplicas     int32  `json:"readyReplicas"`
	UpdatedReplicas   int32  `json:"updatedReplicas"`
	AvailableReplicas int32  `json:"availableReplicas"`
	Observed          bool   `json:"observed"`
}

type ServiceStatus struct {
	Name     string            `json:"name"`
	Role     string            `json:"role,omitempty"`
	Type     string            `json:"type"`
	Selector map[string]string `json:"selector,omitempty"`
}

type EndpointSliceStatus struct {
	Name      string `json:"name"`
	Service   string `json:"service"`
	Ready     int    `json:"ready"`
	Endpoints int    `json:"endpoints"`
}

func NewServer(options Options) *Server {
	refreshMinInterval := ClampRefreshMinInterval(options.RefreshMinInterval)
	recentWindow := ClampRecentWindow(options.RecentWindow)
	server := &Server{
		reader:             options.Reader,
		namespace:          strings.TrimSpace(options.Namespace),
		watchName:          strings.TrimSpace(options.WatchName),
		refreshMinInterval: refreshMinInterval,
		recentWindow:       recentWindow,
		log:                options.Log,
	}
	server.snapshot = Snapshot{
		GeneratedAt:               time.Now().UTC(),
		Namespace:                 server.namespace,
		WatchName:                 server.watchName,
		RefreshMinIntervalSeconds: int64(refreshMinInterval.Seconds()),
		RecentWindowSeconds:       int64(recentWindow.Seconds()),
		Error:                     "status snapshot not generated yet",
	}
	return server
}

func ClampRefreshMinInterval(value time.Duration) time.Duration {
	if value <= 0 {
		value = DefaultRefreshMinInterval
	}
	if value < HardRefreshMinInterval {
		return HardRefreshMinInterval
	}
	return value
}

func ClampRecentWindow(value time.Duration) time.Duration {
	if value <= 0 {
		value = DefaultRecentWindow
	}
	if value < MinRecentWindow {
		return MinRecentWindow
	}
	if value > MaxRecentWindow {
		return MaxRecentWindow
	}
	return value
}

func (s *Server) SetReader(reader client.Reader) {
	s.reader = reader
}

func (s *Server) NeedLeaderElection() bool {
	return false
}

func (s *Server) Start(ctx context.Context) error {
	if s.log.GetSink() != nil {
		logging.Info(s.log, logging.Event{
			Summary: "status snapshotter started",
			Attrs: []any{
				"namespace", s.namespace,
				"watchName", s.watchName,
				"refreshMinInterval", s.refreshMinInterval.String(),
				"recentWindow", s.recentWindow.String(),
			},
		})
	}
	s.refreshAndLog(ctx)
	ticker := time.NewTicker(s.refreshMinInterval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return nil
		case <-ticker.C:
			s.refreshAndLog(ctx)
		}
	}
}

func (s *Server) ExtraHandlers() map[string]http.Handler {
	html := s.HTMLHandler()
	return map[string]http.Handler{
		"/status":      html,
		"/status/":     html,
		"/status.json": s.JSONHandler(),
	}
}

func (s *Server) HTMLHandler() http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/html; charset=utf-8")
		w.Header().Set("Cache-Control", "no-store")
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(statusHTML))
	})
}

func (s *Server) JSONHandler() http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json; charset=utf-8")
		w.Header().Set("Cache-Control", "no-store")
		if err := json.NewEncoder(w).Encode(s.Snapshot()); err != nil && s.log.GetSink() != nil {
			logging.Error(s.log, logging.Event{
				Summary: "status snapshot encode failed",
				Detail:  "failed while encoding the status snapshot as JSON for the HTTP response",
				Err:     err,
			})
		}
	})
}

func (s *Server) Snapshot() Snapshot {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.snapshot
}

func (s *Server) Refresh(ctx context.Context) error {
	if s.reader == nil {
		s.setError("status reader is not configured")
		return nil
	}
	list := &v1alpha1.PgBouncerAuroraList{}
	if err := s.reader.List(ctx, list, client.InNamespace(s.namespace)); err != nil {
		s.setError(err.Error())
		return err
	}
	snapshot := Snapshot{
		GeneratedAt:               time.Now().UTC(),
		Namespace:                 s.namespace,
		WatchName:                 s.watchName,
		RefreshMinIntervalSeconds: int64(s.refreshMinInterval.Seconds()),
		RecentWindowSeconds:       int64(s.recentWindow.Seconds()),
		Resources:                 make([]ResourceStatus, 0, len(list.Items)),
	}
	// EndpointSlices carry kubernetes.io/service-name rather than the operator
	// labels, so they cannot be filtered server-side per resource. List them
	// once per refresh and let each resource pick its own slices from the set.
	endpointSlices := &discoveryv1.EndpointSliceList{}
	endpointSlicesErr := ""
	if err := s.reader.List(ctx, endpointSlices, client.InNamespace(s.namespace)); err != nil {
		endpointSlicesErr = err.Error()
	}
	for i := range list.Items {
		resource := &list.Items[i]
		if !matchesWatchName(s.watchName, resource.Name) {
			continue
		}
		status := resourceStatus(resource)
		status.Kubernetes = s.kubernetesResourceStatus(ctx, resource, endpointSlices.Items, endpointSlicesErr)
		snapshot.Resources = append(snapshot.Resources, status)
		addSummary(&snapshot.Summary, status)
	}
	sort.Slice(snapshot.Resources, func(i int, j int) bool {
		left := snapshot.Resources[i].Namespace + "/" + snapshot.Resources[i].Name
		right := snapshot.Resources[j].Namespace + "/" + snapshot.Resources[j].Name
		return left < right
	})
	snapshot.Summary.Clusters = len(snapshot.Resources)
	s.mu.Lock()
	s.snapshot = snapshot
	s.mu.Unlock()
	return nil
}

func (s *Server) kubernetesResourceStatus(ctx context.Context, resource *v1alpha1.PgBouncerAurora, endpointSlices []discoveryv1.EndpointSlice, endpointSlicesErr string) KubernetesResourceStatus {
	status := KubernetesResourceStatus{}
	selector := client.MatchingLabels{
		render.LabelManagedBy: render.ManagedByValue,
		render.LabelCluster:   render.ClusterLabelValue(resource.Name),
	}
	deployments := &appsv1.DeploymentList{}
	if err := s.reader.List(ctx, deployments, client.InNamespace(resource.Namespace), selector); err != nil {
		status.Error = err.Error()
		return status
	}
	status.Deployments = deploymentStatuses(deployments.Items)

	services := &corev1.ServiceList{}
	if err := s.reader.List(ctx, services, client.InNamespace(resource.Namespace), selector); err != nil {
		status.Error = err.Error()
		return status
	}
	status.Services = serviceStatuses(services.Items)

	if endpointSlicesErr != "" {
		status.Error = endpointSlicesErr
		return status
	}
	serviceNames := make(map[string]bool, len(services.Items))
	for _, service := range services.Items {
		serviceNames[service.Name] = true
	}
	status.EndpointSlices = endpointSliceStatuses(endpointSlices, serviceNames)
	return status
}

func (s *Server) refreshAndLog(ctx context.Context) {
	if err := s.Refresh(ctx); err != nil && s.log.GetSink() != nil {
		logging.Error(s.log, logging.Event{
			Summary: "status snapshot refresh failed",
			Detail:  "periodic refresh that re-lists resources and recomputes the snapshot failed",
			Err:     err,
		})
	}
}

func (s *Server) setError(message string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.snapshot.GeneratedAt = time.Now().UTC()
	s.snapshot.Namespace = s.namespace
	s.snapshot.WatchName = s.watchName
	s.snapshot.RefreshMinIntervalSeconds = int64(s.refreshMinInterval.Seconds())
	s.snapshot.RecentWindowSeconds = int64(s.recentWindow.Seconds())
	s.snapshot.Error = message
}

func resourceStatus(resource *v1alpha1.PgBouncerAurora) ResourceStatus {
	return ResourceStatus{
		Namespace:                    resource.Namespace,
		Name:                         resource.Name,
		State:                        resourceState(resource),
		Generation:                   resource.Generation,
		ObservedGeneration:           resource.Status.ObservedGeneration,
		TopologyHash:                 resource.Status.TopologyHash,
		MembershipHash:               resource.Status.MembershipHash,
		ConsecutiveDiscoveryFailures: resource.Status.ConsecutiveDiscoveryFailures,
		LastDiscoveryTime:            resource.Status.LastDiscoveryTime,
		LastMonitorTime:              resource.Status.LastMonitorTime,
		LastAppliedTime:              resource.Status.LastAppliedTime,
		OperatorClaim:                resource.Status.OperatorClaim,
		LastKnownTopology:            resource.Status.LastKnownTopology,
		LastAppliedMembership:        resource.Status.LastAppliedMembership,
		ServiceSummary:               resource.Status.ServiceSummary,
		MissingInstances:             domain.CloneMissingInstances(resource.Status.MissingInstances),
		Instances:                    cloneInstanceStatuses(resource.Status.Instances),
		Conditions:                   cloneConditions(resource.Status.Conditions),
	}
}

func deploymentStatuses(items []appsv1.Deployment) []DeploymentStatus {
	if len(items) == 0 {
		return nil
	}
	out := make([]DeploymentStatus, 0, len(items))
	for _, deployment := range items {
		desired := int32(0)
		if deployment.Spec.Replicas != nil {
			desired = *deployment.Spec.Replicas
		}
		labels := deployment.Spec.Template.Labels
		out = append(out, DeploymentStatus{
			Name:              deployment.Name,
			Instance:          deployment.Labels[render.LabelInstance],
			Role:              labels[render.LabelRole],
			Traffic:           labels[render.LabelTraffic],
			DesiredReplicas:   desired,
			ReadyReplicas:     deployment.Status.ReadyReplicas,
			UpdatedReplicas:   deployment.Status.UpdatedReplicas,
			AvailableReplicas: deployment.Status.AvailableReplicas,
			Observed:          deployment.Status.ObservedGeneration >= deployment.Generation,
		})
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Name < out[j].Name })
	return out
}

func serviceStatuses(items []corev1.Service) []ServiceStatus {
	if len(items) == 0 {
		return nil
	}
	out := make([]ServiceStatus, 0, len(items))
	for _, service := range items {
		out = append(out, ServiceStatus{
			Name:     service.Name,
			Role:     service.Labels[render.LabelServiceRole],
			Type:     string(service.Spec.Type),
			Selector: cloneStringMap(service.Spec.Selector),
		})
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Name < out[j].Name })
	return out
}

func endpointSliceStatuses(items []discoveryv1.EndpointSlice, serviceNames map[string]bool) []EndpointSliceStatus {
	if len(items) == 0 || len(serviceNames) == 0 {
		return nil
	}
	out := make([]EndpointSliceStatus, 0, len(items))
	for _, endpointSlice := range items {
		serviceName := endpointSlice.Labels[discoveryv1.LabelServiceName]
		if !serviceNames[serviceName] {
			continue
		}
		ready := 0
		for _, endpoint := range endpointSlice.Endpoints {
			if endpoint.Conditions.Ready == nil || *endpoint.Conditions.Ready {
				ready++
			}
		}
		out = append(out, EndpointSliceStatus{
			Name:      endpointSlice.Name,
			Service:   serviceName,
			Ready:     ready,
			Endpoints: len(endpointSlice.Endpoints),
		})
	}
	sort.Slice(out, func(i, j int) bool {
		if out[i].Service == out[j].Service {
			return out[i].Name < out[j].Name
		}
		return out[i].Service < out[j].Service
	})
	return out
}

func addSummary(summary *Summary, resource ResourceStatus) {
	writerMembers := int(resource.ServiceSummary.Writer.Members)
	readerMembers := int(resource.ServiceSummary.Reader.Members)
	if writerMembers == 0 && len(resource.LastAppliedMembership.Writer) > 0 {
		writerMembers = len(resource.LastAppliedMembership.Writer)
	}
	if readerMembers == 0 && len(resource.LastAppliedMembership.Reader) > 0 {
		readerMembers = len(resource.LastAppliedMembership.Reader)
	}
	summary.Writers += writerMembers
	summary.Readers += readerMembers
	summary.DiscoveryFailureStreak += int(resource.ConsecutiveDiscoveryFailures)
	if conditionStatus(resource.Conditions, "Degraded") == metav1.ConditionTrue || resource.State == "Degraded" {
		summary.Degraded++
	}
	if conditionStatus(resource.Conditions, "Frozen") == metav1.ConditionTrue || resource.State == "Frozen" {
		summary.Frozen++
	}
	if resource.ServiceSummary.Reader.FallbackFromWriter {
		summary.ReaderFallbacks++
	}
}

func resourceState(resource *v1alpha1.PgBouncerAurora) string {
	if conditionStatus(resource.Status.Conditions, "Frozen") == metav1.ConditionTrue {
		return "Frozen"
	}
	if conditionStatus(resource.Status.Conditions, "Degraded") == metav1.ConditionTrue {
		return "Degraded"
	}
	if conditionStatus(resource.Status.Conditions, "Reconciled") == metav1.ConditionFalse {
		return "Degraded"
	}
	if resource.Status.ObservedGeneration < resource.Generation {
		return "Progressing"
	}
	return "Ready"
}

func conditionStatus(conditions []metav1.Condition, conditionType string) metav1.ConditionStatus {
	for _, condition := range conditions {
		if condition.Type == conditionType {
			return condition.Status
		}
	}
	return metav1.ConditionUnknown
}

func matchesWatchName(watchName string, name string) bool {
	watchName = strings.TrimSpace(watchName)
	if watchName == "" || watchName == "*" {
		return true
	}
	for _, part := range strings.Split(watchName, ",") {
		item := strings.TrimSpace(part)
		if item == "*" || item == name {
			return true
		}
	}
	return false
}

func cloneInstanceStatuses(in []v1alpha1.InstanceStatus) []v1alpha1.InstanceStatus {
	if len(in) == 0 {
		return nil
	}
	out := make([]v1alpha1.InstanceStatus, len(in))
	copy(out, in)
	return out
}

func cloneConditions(in []metav1.Condition) []metav1.Condition {
	if len(in) == 0 {
		return nil
	}
	out := make([]metav1.Condition, len(in))
	copy(out, in)
	return out
}

func cloneStringMap(in map[string]string) map[string]string {
	if len(in) == 0 {
		return nil
	}
	out := make(map[string]string, len(in))
	for key, value := range in {
		out[key] = value
	}
	return out
}
