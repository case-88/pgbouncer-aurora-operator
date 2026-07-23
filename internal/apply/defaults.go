package apply

import (
	"strings"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/equality"
	"k8s.io/apimachinery/pkg/util/intstr"
)

// applyDeploymentAPIDefaultsForComparison mirrors the apps/v1 Deployment
// defaults materialized by Kubernetes v1.36.2. It is the single source used by
// reconciliation and the API-server fixture tests, and it may only receive a
// comparison copy: the real rendered object must remain free of implicit API
// defaults. When Kubernetes dependencies are upgraded, compare this function
// with pkg/apis/apps/v1.SetObjectDefaults_Deployment and let the S5 envtest
// prove that the local contract still matches a real API server.
func applyDeploymentAPIDefaultsForComparison(deployment *appsv1.Deployment) {
	if deployment.Spec.Replicas == nil {
		value := int32(1)
		deployment.Spec.Replicas = &value
	}
	if deployment.Spec.RevisionHistoryLimit == nil {
		value := int32(10)
		deployment.Spec.RevisionHistoryLimit = &value
	}
	if deployment.Spec.ProgressDeadlineSeconds == nil {
		value := int32(600)
		deployment.Spec.ProgressDeadlineSeconds = &value
	}
	if deployment.Spec.Strategy.Type == "" {
		deployment.Spec.Strategy.Type = appsv1.RollingUpdateDeploymentStrategyType
	}
	if deployment.Spec.Strategy.Type == appsv1.RollingUpdateDeploymentStrategyType {
		if deployment.Spec.Strategy.RollingUpdate == nil {
			deployment.Spec.Strategy.RollingUpdate = &appsv1.RollingUpdateDeployment{}
		}
		if deployment.Spec.Strategy.RollingUpdate.MaxUnavailable == nil {
			value := intstr.FromString("25%")
			deployment.Spec.Strategy.RollingUpdate.MaxUnavailable = &value
		}
		if deployment.Spec.Strategy.RollingUpdate.MaxSurge == nil {
			value := intstr.FromString("25%")
			deployment.Spec.Strategy.RollingUpdate.MaxSurge = &value
		}
	}

	pod := &deployment.Spec.Template.Spec
	if pod.DNSPolicy == "" {
		pod.DNSPolicy = corev1.DNSClusterFirst
	}
	if pod.RestartPolicy == "" {
		pod.RestartPolicy = corev1.RestartPolicyAlways
	}
	if pod.SecurityContext == nil {
		pod.SecurityContext = &corev1.PodSecurityContext{}
	}
	if pod.TerminationGracePeriodSeconds == nil {
		value := int64(corev1.DefaultTerminationGracePeriodSeconds)
		pod.TerminationGracePeriodSeconds = &value
	}
	if pod.SchedulerName == "" {
		pod.SchedulerName = corev1.DefaultSchedulerName
	}
	defaultVolumesForComparison(pod.Volumes)
	defaultContainersForComparison(pod.InitContainers)
	defaultContainersForComparison(pod.Containers)
}

func defaultVolumesForComparison(volumes []corev1.Volume) {
	for i := range volumes {
		volume := &volumes[i]
		if equality.Semantic.DeepEqual(volume.VolumeSource, corev1.VolumeSource{}) {
			volume.EmptyDir = &corev1.EmptyDirVolumeSource{}
		}
		if volume.Secret != nil && volume.Secret.DefaultMode == nil {
			value := int32(corev1.SecretVolumeSourceDefaultMode)
			volume.Secret.DefaultMode = &value
		}
		if volume.ConfigMap != nil && volume.ConfigMap.DefaultMode == nil {
			value := int32(corev1.ConfigMapVolumeSourceDefaultMode)
			volume.ConfigMap.DefaultMode = &value
		}
		if volume.DownwardAPI != nil {
			if volume.DownwardAPI.DefaultMode == nil {
				value := int32(corev1.DownwardAPIVolumeSourceDefaultMode)
				volume.DownwardAPI.DefaultMode = &value
			}
			defaultDownwardAPIItemsForComparison(volume.DownwardAPI.Items)
		}
		if volume.Projected != nil {
			if volume.Projected.DefaultMode == nil {
				value := int32(corev1.ProjectedVolumeSourceDefaultMode)
				volume.Projected.DefaultMode = &value
			}
			for j := range volume.Projected.Sources {
				source := &volume.Projected.Sources[j]
				if source.DownwardAPI != nil {
					defaultDownwardAPIItemsForComparison(source.DownwardAPI.Items)
				}
				if source.ServiceAccountToken != nil && source.ServiceAccountToken.ExpirationSeconds == nil {
					value := int64(3600)
					source.ServiceAccountToken.ExpirationSeconds = &value
				}
			}
		}
	}
}

func defaultDownwardAPIItemsForComparison(items []corev1.DownwardAPIVolumeFile) {
	for i := range items {
		if items[i].FieldRef != nil && items[i].FieldRef.APIVersion == "" {
			items[i].FieldRef.APIVersion = "v1"
		}
	}
}

func defaultContainersForComparison(containers []corev1.Container) {
	for i := range containers {
		container := &containers[i]
		if container.ImagePullPolicy == "" {
			container.ImagePullPolicy = defaultImagePullPolicy(container.Image)
		}
		if container.TerminationMessagePath == "" {
			container.TerminationMessagePath = corev1.TerminationMessagePathDefault
		}
		if container.TerminationMessagePolicy == "" {
			container.TerminationMessagePolicy = corev1.TerminationMessageReadFile
		}
		for j := range container.Ports {
			if container.Ports[j].Protocol == "" {
				container.Ports[j].Protocol = corev1.ProtocolTCP
			}
		}
		for j := range container.Env {
			if source := container.Env[j].ValueFrom; source != nil {
				if source.FieldRef != nil && source.FieldRef.APIVersion == "" {
					source.FieldRef.APIVersion = "v1"
				}
				if source.FileKeyRef != nil && source.FileKeyRef.Optional == nil {
					value := false
					source.FileKeyRef.Optional = &value
				}
			}
		}
		defaultProbeForComparison(container.LivenessProbe)
		defaultProbeForComparison(container.ReadinessProbe)
		defaultProbeForComparison(container.StartupProbe)
		defaultLifecycleForComparison(container.Lifecycle)
	}
}

func defaultImagePullPolicy(image string) corev1.PullPolicy {
	name := image
	if slash := strings.LastIndex(name, "/"); slash >= 0 {
		name = name[slash+1:]
	}
	if strings.Contains(name, "@") {
		return corev1.PullIfNotPresent
	}
	if colon := strings.LastIndex(name, ":"); colon >= 0 {
		if name[colon+1:] == "latest" {
			return corev1.PullAlways
		}
		return corev1.PullIfNotPresent
	}
	return corev1.PullAlways
}

func defaultProbeForComparison(probe *corev1.Probe) {
	if probe == nil {
		return
	}
	if probe.TimeoutSeconds == 0 {
		probe.TimeoutSeconds = 1
	}
	if probe.PeriodSeconds == 0 {
		probe.PeriodSeconds = 10
	}
	if probe.SuccessThreshold == 0 {
		probe.SuccessThreshold = 1
	}
	if probe.FailureThreshold == 0 {
		probe.FailureThreshold = 3
	}
	defaultHTTPGetForComparison(probe.HTTPGet)
	if probe.GRPC != nil && probe.GRPC.Service == nil {
		value := ""
		probe.GRPC.Service = &value
	}
}

func defaultLifecycleForComparison(lifecycle *corev1.Lifecycle) {
	if lifecycle == nil {
		return
	}
	if lifecycle.PostStart != nil {
		defaultHTTPGetForComparison(lifecycle.PostStart.HTTPGet)
	}
	if lifecycle.PreStop != nil {
		defaultHTTPGetForComparison(lifecycle.PreStop.HTTPGet)
	}
}

func defaultHTTPGetForComparison(action *corev1.HTTPGetAction) {
	if action == nil {
		return
	}
	if action.Path == "" {
		action.Path = "/"
	}
	if action.Scheme == "" {
		action.Scheme = corev1.URISchemeHTTP
	}
}
