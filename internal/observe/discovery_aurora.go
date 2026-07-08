package observe

import (
	"context"
	"fmt"
	"regexp"
	"sort"
	"strings"
	"time"

	v1alpha1 "github.com/case-88/pgbouncer-aurora-operator/api/v1alpha1"
	"github.com/case-88/pgbouncer-aurora-operator/internal/domain"
	"sigs.k8s.io/controller-runtime/pkg/log"
)

const MasterSessionID = "MASTER_SESSION_ID"

const (
	auroraWriterEndpointTemplate   = "{clusterName}.cluster-{domainName}"
	auroraReaderEndpointTemplate   = "{clusterName}.cluster-ro-{domainName}"
	auroraInstanceEndpointTemplate = "{instanceName}.{domainName}"
)

var blueGreenInstanceAliasPattern = regexp.MustCompile(`^(.+)-green-[a-z0-9]{6}$`)

type AuroraReplicaStatusRow struct {
	ServerID  string
	SessionID string
}

type InstanceMetadata struct {
	InstanceName       string
	AvailabilityZone   string
	DbiResourceId      string
	Status             string
	InstanceArn        string
	ClusterArn         string
	IsClusterWriter    bool
	ClusterWriterKnown bool
	// Port is the instance endpoint's listen port from DescribeDBInstances. It
	// is the only reliable source of a green cluster's port when it differs from
	// the CR's discovery port; the tolerant probe cannot self-discover it (it
	// would have to already know the port to connect).
	Port int32
}

type RowSource interface {
	Rows(ctx context.Context, resource *v1alpha1.PgBouncerAurora) ([]AuroraReplicaStatusRow, error)
}

type MetadataResolver interface {
	Resolve(ctx context.Context, resource *v1alpha1.PgBouncerAurora, instanceNames []string) (map[string]InstanceMetadata, error)
}

type FreshMetadataResolver interface {
	ResolveFresh(ctx context.Context, resource *v1alpha1.PgBouncerAurora, instanceNames []string) (MetadataResult, error)
}

type MetadataResult struct {
	Instances map[string]InstanceMetadata
	Fresh     bool
}

type Provider struct {
	Rows     RowSource
	Metadata MetadataResolver
}

func (p Provider) Discover(ctx context.Context, resource *v1alpha1.PgBouncerAurora) (domain.DiscoveryResult, error) {
	if p.Rows == nil {
		return domain.DiscoveryResult{Trusted: false, Reason: "aurora row source is not configured"}, nil
	}
	rows, err := p.Rows.Rows(ctx, resource)
	if err != nil {
		return domain.DiscoveryResult{Trusted: false, Reason: fmt.Sprintf("aurora replica status query failed: %v", err)}, nil
	}
	instanceNames := make([]string, 0, len(rows))
	for _, row := range rows {
		if row.ServerID != "" {
			instanceNames = append(instanceNames, row.ServerID)
		}
	}
	metadata := map[string]InstanceMetadata{}
	metadataFresh := false
	metadataErr := ""
	if p.Metadata != nil && len(instanceNames) > 0 {
		metadataCtx, cancel := context.WithTimeout(ctx, metadataTimeout(resource))
		defer cancel()
		if freshResolver, ok := p.Metadata.(FreshMetadataResolver); ok {
			result, resolveErr := freshResolver.ResolveFresh(metadataCtx, resource, uniqueSorted(instanceNames))
			metadata = result.Instances
			metadataFresh = result.Fresh
			err = resolveErr
		} else {
			metadata, err = p.Metadata.Resolve(metadataCtx, resource, uniqueSorted(instanceNames))
		}
		if err != nil {
			metadataErr = err.Error()
			log.FromContext(ctx).Error(err, "rds metadata resolve failed; using aurora replica status only",
				"component", "rdsMetadata",
			)
			metadata = map[string]InstanceMetadata{}
			metadataFresh = false
		}
	}
	result := BuildResult(resource, rows, metadata)
	result.RDSMetadataFresh = metadataFresh
	result.RDSMetadata = rdsMetadataObservations(metadata)
	if metadataErr != "" {
		result.Reason = fmt.Sprintf("%s; rds metadata refresh failed; using fallback", result.Reason)
	}
	return result, nil
}

func metadataTimeout(resource *v1alpha1.PgBouncerAurora) time.Duration {
	return discoveryTimeout(resource)
}

func BuildResult(resource *v1alpha1.PgBouncerAurora, rows []AuroraReplicaStatusRow, metadata map[string]InstanceMetadata) domain.DiscoveryResult {
	if len(rows) == 0 {
		return untrusted("aurora_replica_status returned no rows")
	}
	previous := previousTopology(resource)
	seen := map[string]struct{}{}
	instances := make([]domain.InstanceObservation, 0, len(rows))
	writerCount := 0
	blueGreenAliasDetected := false
	for _, row := range rows {
		rawName := strings.TrimSpace(row.ServerID)
		name, blueGreenAlias := normalizeBlueGreenInstanceName(rawName)
		if blueGreenAlias {
			blueGreenAliasDetected = true
		}
		if name == "" {
			return untrusted("aurora_replica_status row has empty server_id")
		}
		if _, ok := seen[name]; ok {
			return untrusted(fmt.Sprintf("duplicate instanceName %q", name))
		}
		seen[name] = struct{}{}

		meta := metadataForInstance(metadata, rawName, name)
		role := RoleFromSessionID(row.SessionID)
		if role == domain.RoleWriter {
			writerCount++
		}
		endpoint := endpointForDiscoveredInstance(resource, rawName, name, previous)
		if endpoint == "" {
			return untrusted(fmt.Sprintf("endpoint missing for instance %q", name))
		}
		zone := availabilityZoneForInstance(name, meta, previous)
		dbiResourceId := dbiResourceIdForInstance(name, meta, previous)
		port := portForInstance(resource, name, previous)
		if port == 0 {
			port = 5432
		}
		instances = append(instances, domain.InstanceObservation{
			Name:             name,
			Endpoint:         endpoint,
			Port:             port,
			Role:             role,
			AvailabilityZone: zone,
			DbiResourceId:    dbiResourceId,
		})
	}
	if writerCount != 1 {
		return untrusted(fmt.Sprintf("expected exactly one writer, got %d", writerCount))
	}
	if len(instances) == 0 {
		return untrusted("no usable instances discovered")
	}
	sort.Slice(instances, func(i, j int) bool { return instances[i].Name < instances[j].Name })
	return domain.DiscoveryResult{Trusted: true, Instances: instances, Reason: "aurora discovery succeeded", BlueGreenAliasDetected: blueGreenAliasDetected}
}

func normalizeBlueGreenInstanceName(name string) (string, bool) {
	name = strings.TrimSpace(name)
	matches := blueGreenInstanceAliasPattern.FindStringSubmatch(name)
	if len(matches) != 2 || strings.TrimSpace(matches[1]) == "" {
		return name, false
	}
	return strings.TrimSpace(matches[1]), true
}

func metadataForInstance(metadata map[string]InstanceMetadata, rawName string, canonicalName string) InstanceMetadata {
	if item, ok := metadata[rawName]; ok {
		return item
	}
	return metadata[canonicalName]
}

func rdsMetadataObservations(metadata map[string]InstanceMetadata) []domain.RDSMetadataObservation {
	if len(metadata) == 0 {
		return nil
	}
	out := make([]domain.RDSMetadataObservation, 0, len(metadata))
	for _, item := range metadata {
		if strings.TrimSpace(item.InstanceName) == "" {
			continue
		}
		out = append(out, domain.RDSMetadataObservation{
			InstanceName:       item.InstanceName,
			Status:             item.Status,
			InstanceArn:        item.InstanceArn,
			ClusterArn:         item.ClusterArn,
			IsClusterWriter:    item.IsClusterWriter,
			ClusterWriterKnown: item.ClusterWriterKnown,
		})
	}
	sort.Slice(out, func(i, j int) bool { return out[i].InstanceName < out[j].InstanceName })
	return out
}

func RoleFromSessionID(sessionID string) domain.Role {
	if strings.EqualFold(strings.TrimSpace(sessionID), MasterSessionID) {
		return domain.RoleWriter
	}
	return domain.RoleReader
}

func previousTopology(resource *v1alpha1.PgBouncerAurora) map[string]v1alpha1.InstanceTopologyStatus {
	out := map[string]v1alpha1.InstanceTopologyStatus{}
	if resource == nil {
		return out
	}
	for _, instance := range resource.Status.LastKnownTopology.Instances {
		name := strings.TrimSpace(instance.InstanceName)
		if name != "" {
			out[name] = instance
		}
	}
	for _, instance := range resource.Status.MissingInstances {
		name := strings.TrimSpace(instance.InstanceName)
		if name == "" {
			continue
		}
		if _, ok := out[name]; ok {
			continue
		}
		out[name] = v1alpha1.InstanceTopologyStatus{
			InstanceName:     name,
			Endpoint:         instance.Endpoint,
			Port:             instance.Port,
			Role:             instance.Role,
			AvailabilityZone: instance.AvailabilityZone,
			DbiResourceId:    instance.DbiResourceId,
		}
	}
	return out
}

func endpointForDiscoveredInstance(resource *v1alpha1.PgBouncerAurora, rawName string, canonicalName string, previous map[string]v1alpha1.InstanceTopologyStatus) string {
	endpoint := endpointForInstance(resource, rawName, previous)
	if endpoint != "" {
		return endpoint
	}
	return endpointForInstance(resource, canonicalName, previous)
}

func endpointForInstance(resource *v1alpha1.PgBouncerAurora, name string, previous map[string]v1alpha1.InstanceTopologyStatus) string {
	if resource != nil && strings.TrimSpace(resource.Spec.Discovery.DomainName) != "" {
		return AuroraInstanceEndpoint(name, resource.Spec.Discovery.DomainName)
	}
	if item, ok := previous[name]; ok {
		return strings.TrimSpace(item.Endpoint)
	}
	return ""
}

func availabilityZoneForInstance(name string, meta InstanceMetadata, previous map[string]v1alpha1.InstanceTopologyStatus) string {
	if strings.TrimSpace(meta.AvailabilityZone) != "" {
		return strings.TrimSpace(meta.AvailabilityZone)
	}
	if item, ok := previous[name]; ok {
		return strings.TrimSpace(item.AvailabilityZone)
	}
	return ""
}

func dbiResourceIdForInstance(name string, meta InstanceMetadata, previous map[string]v1alpha1.InstanceTopologyStatus) string {
	if strings.TrimSpace(meta.DbiResourceId) != "" {
		return strings.TrimSpace(meta.DbiResourceId)
	}
	if item, ok := previous[name]; ok {
		return strings.TrimSpace(item.DbiResourceId)
	}
	return ""
}

func portForInstance(resource *v1alpha1.PgBouncerAurora, name string, previous map[string]v1alpha1.InstanceTopologyStatus) int32 {
	if resource != nil && resource.Spec.Discovery.Port > 0 {
		return resource.Spec.Discovery.Port
	}
	if item, ok := previous[name]; ok && item.Port > 0 {
		return item.Port
	}
	return 0
}

func uniqueSorted(values []string) []string {
	set := map[string]struct{}{}
	for _, value := range values {
		if value != "" {
			set[value] = struct{}{}
		}
	}
	out := make([]string, 0, len(set))
	for value := range set {
		out = append(out, value)
	}
	sort.Strings(out)
	return out
}

func untrusted(reason string) domain.DiscoveryResult {
	return domain.DiscoveryResult{Trusted: false, Reason: reason}
}

func AuroraWriterEndpoint(clusterName string, domainName string) string {
	return renderAuroraEndpoint(auroraWriterEndpointTemplate, map[string]string{
		"clusterName": clusterName,
		"domainName":  domainName,
	})
}

func AuroraReaderEndpoint(clusterName string, domainName string) string {
	return renderAuroraEndpoint(auroraReaderEndpointTemplate, map[string]string{
		"clusterName": clusterName,
		"domainName":  domainName,
	})
}

func AuroraInstanceEndpoint(instanceName string, domainName string) string {
	return renderAuroraEndpoint(auroraInstanceEndpointTemplate, map[string]string{
		"instanceName": instanceName,
		"domainName":   domainName,
	})
}

func renderAuroraEndpoint(template string, values map[string]string) string {
	out := template
	for key, value := range values {
		out = strings.ReplaceAll(out, "{"+key+"}", strings.TrimSpace(value))
	}
	return out
}
