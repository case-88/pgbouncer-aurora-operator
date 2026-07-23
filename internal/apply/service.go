package apply

import (
	"fmt"
	"sort"
	"strconv"
	"strings"

	corev1 "k8s.io/api/core/v1"
	policyv1 "k8s.io/api/policy/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/intstr"

	v1alpha1 "github.com/case-88/pgbouncer-aurora-operator/api/v1alpha1"
	"github.com/case-88/pgbouncer-aurora-operator/internal/contract"
)

const (
	pdbNameSuffix = "-pdb"

	externalDNSHostnameAnnotation = "external-dns.alpha.kubernetes.io/hostname"
	externalDNSTargetAnnotation   = "external-dns.alpha.kubernetes.io/target"
	externalDNSTTLAnnotation      = "external-dns.alpha.kubernetes.io/ttl"
)

func serviceSpecForRole(cr *v1alpha1.PgBouncerAurora, role string) v1alpha1.ServiceSpec {
	if role == contract.RoleReader {
		return cr.Spec.Services.Reader
	}
	return cr.Spec.Services.Writer
}

func renderService(cr *v1alpha1.PgBouncerAurora, role string, spec v1alpha1.ServiceSpec, listenPort int32) (*corev1.Service, error) {
	labels := mergeStringMap(roleLabels(cr, role), spec.Labels)
	annotations, err := mergeExternalDNSAnnotations(spec.Annotations, spec.ExternalDNS)
	if err != nil {
		return nil, err
	}
	port := listenPort
	if spec.Port != nil {
		port = *spec.Port
	}
	protocol := spec.Protocol
	if protocol == "" {
		protocol = corev1.ProtocolTCP
	}
	service := &corev1.Service{
		ObjectMeta: metav1.ObjectMeta{Namespace: cr.Namespace, Name: RoleName(cr, role), Labels: labels, Annotations: annotations},
		Spec: corev1.ServiceSpec{
			Type:                          normalizedServiceType(spec.Type),
			Selector:                      roleLabels(cr, role),
			SessionAffinity:               normalizedSessionAffinity(spec.SessionAffinity),
			SessionAffinityConfig:         copyDeep(spec.SessionAffinityConfig, (*corev1.SessionAffinityConfig).DeepCopyInto),
			InternalTrafficPolicy:         clonePtr(spec.InternalTrafficPolicy),
			ExternalTrafficPolicy:         normalizedExternalTrafficPolicy(spec.ExternalTrafficPolicy, normalizedServiceType(spec.Type)),
			LoadBalancerClass:             clonePtr(spec.LoadBalancerClass),
			LoadBalancerSourceRanges:      append([]string(nil), spec.LoadBalancerSourceRanges...),
			AllocateLoadBalancerNodePorts: clonePtr(spec.AllocateLoadBalancerNodePorts),
			HealthCheckNodePort:           dereferenceInt32(spec.HealthCheckNodePort),
			ExternalIPs:                   append([]string(nil), spec.ExternalIPs...),
			IPFamilyPolicy:                clonePtr(spec.IPFamilyPolicy),
			IPFamilies:                    append([]corev1.IPFamily(nil), spec.IPFamilies...),
			Ports: []corev1.ServicePort{{
				Name:        "pgbouncer",
				Protocol:    protocol,
				Port:        port,
				TargetPort:  intstr.FromString("pgbouncer"),
				AppProtocol: clonePtr(spec.AppProtocol),
				NodePort:    dereferenceInt32(spec.NodePort),
			}},
		},
	}
	return service, nil
}

func normalizedServiceType(value corev1.ServiceType) corev1.ServiceType {
	if value == "" {
		return corev1.ServiceTypeClusterIP
	}
	return value
}

func normalizedSessionAffinity(value corev1.ServiceAffinity) corev1.ServiceAffinity {
	if value == "" {
		return corev1.ServiceAffinityNone
	}
	return value
}

func normalizedExternalTrafficPolicy(value corev1.ServiceExternalTrafficPolicy, serviceType corev1.ServiceType) corev1.ServiceExternalTrafficPolicy {
	// Kubernetes rejects this field on ClusterIP Services, including the
	// otherwise-default value Cluster.
	if serviceType != corev1.ServiceTypeNodePort && serviceType != corev1.ServiceTypeLoadBalancer {
		return ""
	}
	if value == "" {
		return corev1.ServiceExternalTrafficPolicyCluster
	}
	return value
}

func externalDNSAnnotations(spec *v1alpha1.ExternalDNSSpec) (map[string]string, error) {
	if spec == nil {
		return nil, nil
	}
	hostnames := make([]string, 0, len(spec.Hostnames))
	seen := make(map[string]bool, len(spec.Hostnames))
	for _, hostname := range spec.Hostnames {
		hostname = strings.TrimSpace(hostname)
		if hostname == "" {
			return nil, fmt.Errorf("externalDNS.hostnames must not contain an empty value")
		}
		if !seen[hostname] {
			seen[hostname] = true
			hostnames = append(hostnames, hostname)
		}
	}
	if len(hostnames) == 0 {
		return nil, fmt.Errorf("externalDNS.hostnames is required when externalDNS is set")
	}
	sort.Strings(hostnames)
	annotations := map[string]string{externalDNSHostnameAnnotation: strings.Join(hostnames, ",")}
	if target := strings.TrimSpace(spec.Target); target != "" {
		annotations[externalDNSTargetAnnotation] = target
	}
	if spec.TTL != nil {
		if *spec.TTL < 1 {
			return nil, fmt.Errorf("externalDNS.ttl must be positive")
		}
		annotations[externalDNSTTLAnnotation] = strconv.FormatInt(*spec.TTL, 10)
	}
	return annotations, nil
}

func mergeExternalDNSAnnotations(user map[string]string, externalDNS *v1alpha1.ExternalDNSSpec) (map[string]string, error) {
	annotations := copyStringMap(user)
	generated, err := externalDNSAnnotations(externalDNS)
	if err != nil {
		return nil, err
	}
	for key, value := range generated {
		if current, found := annotations[key]; found && current != value {
			return nil, fmt.Errorf("annotations[%q]=%q conflicts with externalDNS value %q", key, current, value)
		}
		if annotations == nil {
			annotations = map[string]string{}
		}
		annotations[key] = value
	}
	return annotations, nil
}

func renderPDB(cr *v1alpha1.PgBouncerAurora, role string, spec *v1alpha1.PodDisruptionBudgetSpec) *policyv1.PodDisruptionBudget {
	if spec == nil {
		return nil
	}
	return &policyv1.PodDisruptionBudget{
		ObjectMeta: metav1.ObjectMeta{Namespace: cr.Namespace, Name: pdbName(cr, role), Labels: roleLabels(cr, role)},
		Spec: policyv1.PodDisruptionBudgetSpec{
			MinAvailable:               clonePtr(spec.MinAvailable),
			MaxUnavailable:             clonePtr(spec.MaxUnavailable),
			UnhealthyPodEvictionPolicy: clonePtr(spec.UnhealthyPodEvictionPolicy),
			Selector:                   &metav1.LabelSelector{MatchLabels: roleLabels(cr, role)},
		},
	}
}

func pdbName(cr *v1alpha1.PgBouncerAurora, role string) string {
	return RoleName(cr, role) + pdbNameSuffix
}
