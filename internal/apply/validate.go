package apply

import (
	"fmt"
	"strconv"
	"strings"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"

	v1alpha1 "github.com/case-88/pgbouncer-aurora-operator/api/v1alpha1"
	"github.com/case-88/pgbouncer-aurora-operator/internal/contract"
)

var reservedVolumeNames = map[string]struct{}{
	"config":         {},
	"manager-secret": {},
	"user-secret":    {},
	"socket":         {},
}

var reservedContainerNames = map[string]struct{}{
	"pgbouncer":  {},
	"agent":      {},
	"agent-init": {},
}

func validateWorkload(workload v1alpha1.WorkloadSpec, role, socketDir string) error {
	if workload.Replicas != nil && *workload.Replicas < 1 {
		return fmt.Errorf("replicas must be at least one")
	}
	if workload.TerminationGracePeriodSeconds != nil && *workload.TerminationGracePeriodSeconds < 0 {
		return fmt.Errorf("terminationGracePeriodSeconds must not be negative")
	}
	if workload.Strategy != nil && workload.Strategy.Type != "" && workload.Strategy.Type != appsv1.RollingUpdateDeploymentStrategyType {
		return fmt.Errorf("strategy.type=%q is unsafe; only RollingUpdate is supported", workload.Strategy.Type)
	}
	if err := validateTemplateLabels(workload.DeploymentMetadata.Labels, "deploymentMetadata.labels"); err != nil {
		return err
	}
	if err := validateTemplateLabels(workload.PodMetadata.Labels, "podMetadata.labels"); err != nil {
		return err
	}
	if err := validateVolumes(workload.Volumes); err != nil {
		return err
	}
	if err := validateExtensionContainers(workload.ExtraInitContainers, workload.Sidecars, workload.Volumes); err != nil {
		return err
	}
	if err := validatePgBouncerMounts(workload.VolumeMounts, workload.Volumes, socketDir); err != nil {
		return err
	}
	if err := validatePDB(workload.PodDisruptionBudget); err != nil {
		return err
	}
	return nil
}

func validateTemplateLabels(labels map[string]string, field string) error {
	for _, key := range []string{LabelCluster, LabelRole} {
		if _, found := labels[key]; found {
			return fmt.Errorf("%s cannot set operator-owned label %q", field, key)
		}
	}
	return nil
}

func validateVolumes(volumes []corev1.Volume) error {
	seen := make(map[string]bool, len(volumes))
	for _, volume := range volumes {
		if strings.TrimSpace(volume.Name) == "" {
			return fmt.Errorf("volume name is required")
		}
		if _, reserved := reservedVolumeNames[volume.Name]; reserved {
			return fmt.Errorf("volume %q is operator-owned", volume.Name)
		}
		if seen[volume.Name] {
			return fmt.Errorf("volume %q is duplicated", volume.Name)
		}
		seen[volume.Name] = true
	}
	return nil
}

func validateExtensionContainers(extraInit, sidecars []corev1.Container, volumes []corev1.Volume) error {
	seen := make(map[string]bool, len(extraInit)+len(sidecars))
	availableVolumes := userVolumeSet(volumes)
	for _, group := range [][]corev1.Container{extraInit, sidecars} {
		for _, container := range group {
			if strings.TrimSpace(container.Name) == "" {
				return fmt.Errorf("extra container name is required")
			}
			if _, reserved := reservedContainerNames[container.Name]; reserved {
				return fmt.Errorf("container %q is operator-owned", container.Name)
			}
			if seen[container.Name] {
				return fmt.Errorf("extra container %q is duplicated", container.Name)
			}
			seen[container.Name] = true
			for _, mount := range container.VolumeMounts {
				if strings.TrimSpace(mount.Name) == "" || strings.TrimSpace(mount.MountPath) == "" {
					return fmt.Errorf("extra container %q has an incomplete volume mount", container.Name)
				}
				if _, reserved := reservedVolumeNames[mount.Name]; reserved {
					return fmt.Errorf("extra container %q cannot mount operator-owned volume %q", container.Name, mount.Name)
				}
				if !availableVolumes[mount.Name] {
					return fmt.Errorf("extra container %q mounts undefined volume %q", container.Name, mount.Name)
				}
			}
		}
	}
	return nil
}

func validatePgBouncerMounts(mounts []corev1.VolumeMount, volumes []corev1.Volume, socketDir string) error {
	protected := []string{"/etc/pgbouncer", contract.SecretMountManager, contract.SecretMountUser, socketDir}
	availableVolumes := userVolumeSet(volumes)
	for _, mount := range mounts {
		if strings.TrimSpace(mount.Name) == "" || strings.TrimSpace(mount.MountPath) == "" {
			return fmt.Errorf("pgbouncer.volumeMounts has an incomplete volume mount")
		}
		if _, reserved := reservedVolumeNames[mount.Name]; reserved {
			return fmt.Errorf("pgbouncer.volumeMounts cannot mount operator-owned volume %q", mount.Name)
		}
		if !availableVolumes[mount.Name] {
			return fmt.Errorf("pgbouncer.volumeMounts references undefined volume %q", mount.Name)
		}
		for _, path := range protected {
			if mountPathOverlaps(mount.MountPath, path) {
				return fmt.Errorf("pgbouncer.volumeMounts path %q overlaps operator-owned path %q", mount.MountPath, path)
			}
		}
	}
	return nil
}

func userVolumeSet(volumes []corev1.Volume) map[string]bool {
	set := make(map[string]bool, len(volumes))
	for _, volume := range volumes {
		set[volume.Name] = true
	}
	return set
}

func mountPathOverlaps(left, right string) bool {
	left = strings.TrimSuffix(strings.TrimSpace(left), "/")
	right = strings.TrimSuffix(strings.TrimSpace(right), "/")
	if left == "" || right == "" {
		return false
	}
	return left == right || strings.HasPrefix(left, right+"/") || strings.HasPrefix(right, left+"/")
}

func validatePDB(pdb *v1alpha1.PodDisruptionBudgetSpec) error {
	if pdb == nil {
		return nil
	}
	if (pdb.MinAvailable == nil) == (pdb.MaxUnavailable == nil) {
		return fmt.Errorf("podDisruptionBudget requires exactly one of minAvailable or maxUnavailable")
	}
	if pdb.UnhealthyPodEvictionPolicy != nil {
		value := string(*pdb.UnhealthyPodEvictionPolicy)
		if value != "IfHealthyBudget" && value != "AlwaysAllow" {
			return fmt.Errorf("podDisruptionBudget.unhealthyPodEvictionPolicy=%q is invalid", value)
		}
	}
	return nil
}

func validatePgBouncerConfig(cr *v1alpha1.PgBouncerAurora) (contract.RuntimeSettings, error) {
	runtimeSettings, err := contract.ResolveRuntimeSettings(cr.Spec.PgBouncer.Config.PgBouncer)
	if err != nil {
		return contract.RuntimeSettings{}, fmt.Errorf("invalid common PgBouncer config: %w", err)
	}
	for _, fixed := range []string{"/etc/pgbouncer", contract.SecretMountManager, contract.SecretMountUser} {
		if mountPathOverlaps(runtimeSettings.SocketDir, fixed) {
			return contract.RuntimeSettings{}, fmt.Errorf("invalid common PgBouncer config: unix_socket_dir %q overlaps operator-owned path %q", runtimeSettings.SocketDir, fixed)
		}
	}

	for _, role := range []string{contract.RoleWriter, contract.RoleReader} {
		override := cr.Spec.PgBouncer.Writer.Config
		if role == contract.RoleReader {
			override = cr.Spec.PgBouncer.Reader.Config
		}
		for _, key := range []string{"listen_addr", "listen_port", "unix_socket_dir", "unix_socket_mode", "pidfile"} {
			if configHasKey(override.PgBouncer, key) {
				return contract.RuntimeSettings{}, fmt.Errorf("invalid %s PgBouncer config: %s is common-only", role, key)
			}
		}

		config := cr.Spec.PgBouncer.ConfigForRole(role)
		desired := contract.Desired{
			Settings:  config.PgBouncer,
			Databases: config.Databases,
			Users:     config.Users,
			Peers:     config.Peers,
		}
		if err := desired.ValidateConfig(); err != nil {
			return contract.RuntimeSettings{}, fmt.Errorf("invalid %s PgBouncer config: %w", role, err)
		}
		if err := validateSocketMode(runtimeSettings, effectiveWorkload(cr, role)); err != nil {
			return contract.RuntimeSettings{}, fmt.Errorf("invalid %s PgBouncer config: %w", role, err)
		}
	}
	return runtimeSettings, nil
}

func configHasKey(options map[string]string, wanted string) bool {
	for key := range options {
		if strings.EqualFold(key, wanted) {
			return true
		}
	}
	return false
}

func validateSocketMode(settings contract.RuntimeSettings, workload v1alpha1.WorkloadSpec) error {
	mode, err := strconv.ParseUint(settings.SocketMode, 8, 12)
	if err != nil {
		return fmt.Errorf("unix_socket_mode=%q is invalid", settings.SocketMode)
	}
	if mode&0o002 != 0 {
		return nil
	}

	podSecurity := workload.PodSecurityContext
	containerSecurity := workload.ContainerSecurityContext
	if podSecurity != nil && podSecurity.RunAsUser != nil && mode&0o200 != 0 {
		if containerSecurity == nil || containerSecurity.RunAsUser == nil || *containerSecurity.RunAsUser == *podSecurity.RunAsUser {
			return nil
		}
	}
	if podSecurity != nil && podSecurity.RunAsGroup != nil && mode&0o020 != 0 {
		if containerSecurity == nil || containerSecurity.RunAsGroup == nil || *containerSecurity.RunAsGroup == *podSecurity.RunAsGroup {
			return nil
		}
	}
	return fmt.Errorf("unix_socket_mode=%s must allow other write or the Pod must declare a shared writable runAsUser/runAsGroup for PgBouncer and agent", settings.SocketMode)
}

func validateServiceSpec(spec v1alpha1.ServiceSpec, listenPort int32, role string) error {
	if err := validateTemplateLabels(spec.Labels, fmt.Sprintf("services.%s.labels", role)); err != nil {
		return err
	}
	serviceType := normalizedServiceType(spec.Type)
	if serviceType != corev1.ServiceTypeClusterIP && serviceType != corev1.ServiceTypeNodePort && serviceType != corev1.ServiceTypeLoadBalancer {
		return fmt.Errorf("invalid %s Service template: type %q is unsupported; ExternalName is not a PgBouncer data plane", role, serviceType)
	}
	port := listenPort
	if spec.Port != nil {
		port = *spec.Port
	}
	if port < 1 || port > 65535 {
		return fmt.Errorf("invalid %s Service template: port must be from 1 to 65535", role)
	}
	if spec.Protocol != "" && spec.Protocol != corev1.ProtocolTCP {
		return fmt.Errorf("invalid %s Service template: protocol %q is unsupported; PgBouncer requires TCP", role, spec.Protocol)
	}
	if spec.NodePort != nil && serviceType != corev1.ServiceTypeNodePort && serviceType != corev1.ServiceTypeLoadBalancer {
		return fmt.Errorf("invalid %s Service template: nodePort requires NodePort or LoadBalancer type", role)
	}
	if spec.SessionAffinityConfig != nil && spec.SessionAffinity != corev1.ServiceAffinityClientIP {
		return fmt.Errorf("invalid %s Service template: sessionAffinityConfig requires sessionAffinity=ClientIP", role)
	}
	if spec.ExternalTrafficPolicy != "" && serviceType != corev1.ServiceTypeNodePort && serviceType != corev1.ServiceTypeLoadBalancer {
		return fmt.Errorf("invalid %s Service template: externalTrafficPolicy requires NodePort or LoadBalancer type", role)
	}
	if spec.LoadBalancerClass != nil || len(spec.LoadBalancerSourceRanges) > 0 || spec.AllocateLoadBalancerNodePorts != nil {
		if serviceType != corev1.ServiceTypeLoadBalancer {
			return fmt.Errorf("invalid %s Service template: load balancer fields require LoadBalancer type", role)
		}
	}
	if spec.HealthCheckNodePort != nil && (serviceType != corev1.ServiceTypeLoadBalancer || spec.ExternalTrafficPolicy != corev1.ServiceExternalTrafficPolicyLocal) {
		return fmt.Errorf("invalid %s Service template: healthCheckNodePort requires LoadBalancer with externalTrafficPolicy=Local", role)
	}
	if _, err := externalDNSAnnotations(spec.ExternalDNS); err != nil {
		return fmt.Errorf("invalid %s Service template: %w", role, err)
	}
	if err := validateExternalDNSAnnotationConflicts(spec.Annotations, spec.ExternalDNS); err != nil {
		return fmt.Errorf("invalid %s Service template: %w", role, err)
	}
	return nil
}

func validateExternalDNSAnnotationConflicts(annotations map[string]string, externalDNS *v1alpha1.ExternalDNSSpec) error {
	generated, err := externalDNSAnnotations(externalDNS)
	if err != nil {
		return err
	}
	for key, value := range generated {
		if current, found := annotations[key]; found && current != value {
			return fmt.Errorf("annotations[%q]=%q conflicts with externalDNS value %q", key, current, value)
		}
	}
	return nil
}
