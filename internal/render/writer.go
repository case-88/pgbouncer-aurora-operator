package render

import (
	"encoding/json"
	"fmt"
	"strings"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/intstr"

	v1alpha1 "github.com/case-88/pgbouncer-aurora-operator/api/v1alpha1"
	"github.com/case-88/pgbouncer-aurora-operator/internal/contract"
	"github.com/case-88/pgbouncer-aurora-operator/internal/domain"
)

// Writer file layout shared between the operator's rendering and the
// agent's runtime: the agent owns these paths inside the Pod.
const (
	WriterInstanceName      = "writer"
	WriterGeneratedINIPath  = "/etc/pgbouncer/generated/pgbouncer.ini"
	WriterGeneratedAuthPath = "/etc/pgbouncer/generated/userlist.txt"
	WriterSocketDir         = "/var/run/pgbouncer"
)

// WriterINI renders pgbouncer.ini for the writer. It reuses
// the regular per-instance renderer and then forces the keys the agent
// architecture depends on, which user config must not be able to break: the
// generated file paths, the local admin console accounts, and the unix
// socket the agent connects through.
func WriterINI(spec v1alpha1.PgBouncerAuroraSpec, backend domain.InstanceObservation, manager contract.ManagerSecret) string {
	// The operator-managed keys (auth_file, unix_socket_dir, admin/stats
	// accounts) are forced AFTER the user override merge inside
	// renderPgBouncerINI, so a writer/reader config override cannot clobber the
	// local admin console account or the unix socket the agent connects through.
	return renderPgBouncerINI(spec, backend, &manager)
}

// mergeUsernames appends add[] to the comma-separated existing usernames,
// preserving the user's order and dropping duplicates.
func mergeUsernames(existing string, add []string) string {
	seen := map[string]bool{}
	out := make([]string, 0)
	appendName := func(name string) {
		name = strings.TrimSpace(name)
		if name == "" || seen[name] {
			return
		}
		seen[name] = true
		out = append(out, name)
	}
	for _, name := range strings.Split(existing, ",") {
		appendName(name)
	}
	for _, name := range add {
		appendName(name)
	}
	return strings.Join(out, ",")
}

// WriterName is the writer deployment/ConfigMap name: <cr>-writer.
func WriterName(owner *v1alpha1.PgBouncerAurora) string {
	return InstanceResourceName(owner.Name, WriterInstanceName)
}

// IsWriterInstance reports whether an instance label names the writer
// (as opposed to a per-instance Aurora reader). Per-instance live-pod membership
// code uses this to leave the writer's static labels alone: the fixed
// writer shares the managed-by/cluster labels but is never in the per-instance
// plan maps.
func IsWriterInstance(instanceName string) bool {
	return instanceName == WriterInstanceName
}

// Writer volume and mount layout. The agent renders files into the
// generated emptyDir and steers PgBouncer over the shared unix socket, so
// backend switches never restart the Pod.
const (
	writerGeneratedVolume = "generated"
	writerSocketVolume    = "socket"
	writerManagerVolume   = "manager-secret"
	writerAppAuthVolume   = "app-userlist"

	writerManagerMountPath = "/etc/pgbouncer/manager"
	writerAppAuthMountPath = "/etc/pgbouncer/app-userlist"
	agentReadyPort         = 8093
)

// WriterDeployment renders the fixed <cr>-writer deployment: the regular
// PgBouncer container plus the config-agent as init container (seed files
// before first start) and sidecar (converge on the desired ConfigMap).
//
// The agent configuration hash is supplied by the upgrade plan. It changes only
// when that plan selects this Deployment, so ConfigMap updates still flow
// through the agent's PAUSE/RELOAD path instead of a Pod rollout.
func WriterDeployment(owner *v1alpha1.PgBouncerAurora, agentImage, agentConfigHash string) *appsv1.Deployment {
	listenPort := ListenPort(owner.Spec)
	wl := domain.EffectiveWorkload(owner.Spec.PgBouncer, WriterInstanceName, true)
	labels := mergeMap(wl.Labels, baseLabels(owner.Name, WriterInstanceName))
	delete(labels, LabelDbiResourceID)
	deploymentLabels := cloneMap(labels)
	// The writer's membership is effectively static: always the writer,
	// always traffic-capable. Dynamic gating lives on the reader side.
	ApplyRoleTemplateLabels(deploymentLabels, labels, v1alpha1.RoleWriter, TrafficTrueValue)

	replicas := int32(1)
	if wl.Replicas != nil && *wl.Replicas > 0 {
		replicas = *wl.Replicas
	}

	spec := podSpec(owner, WriterInstanceName, listenPort)
	spec.InitContainers = append(spec.InitContainers, agentContainer(owner, agentImage, WriterName(owner), true))
	for i := range spec.Containers {
		if spec.Containers[i].Name == "pgbouncer" {
			spec.Containers[i] = writerPgBouncerContainer(spec.Containers[i])
		}
	}
	spec.Containers = append(spec.Containers, agentContainer(owner, agentImage, WriterName(owner), false))
	spec.Volumes = writerVolumes(owner, spec.Volumes)

	deployment := &appsv1.Deployment{
		ObjectMeta: metav1.ObjectMeta{
			Name:        WriterName(owner),
			Namespace:   owner.Namespace,
			Labels:      deploymentLabels,
			Annotations: mergeMap(wl.Annotations, map[string]string{AnnotationClusterName: owner.Name}),
		},
		Spec: appsv1.DeploymentSpec{
			Replicas: &replicas,
			Strategy: rollingUpdateStrategy(),
			Selector: &metav1.LabelSelector{MatchLabels: baseLabels(owner.Name, WriterInstanceName)},
			Template: corev1.PodTemplateSpec{
				ObjectMeta: metav1.ObjectMeta{
					Labels:      labels,
					Annotations: cloneMap(wl.Annotations),
				},
				Spec: spec,
			},
		},
	}
	applyAgentConfigurationHash(deployment, agentConfigHash)
	return deployment
}

// ReaderAgentDeployment renders a per-instance reader deployment in the
// agent-managed layout: same naming, labels, and traffic machinery as the
// classic per-instance deployment, but config arrives through the desired
// ConfigMap and the agent applies it — a blue/green bulk swap or a settle
// rename never rolls the pod. PgBouncer config-hash annotations are stripped
// for the same reason: config changes must flow through RELOAD, not rollouts.
// The separate agent configuration hash is retained only when the pure upgrade
// plan selects this Deployment, which makes staged image rollouts observable.
func ReaderAgentDeployment(input InstanceRenderInput, agentImage, agentConfigHash string) *appsv1.Deployment {
	deployment := InstanceDeployment(input)
	desiredName := instanceResourceName(input.Owner.Name, input.Instance.Name)
	for _, annotations := range []map[string]string{deployment.Annotations, deployment.Spec.Template.Annotations} {
		delete(annotations, AnnotationConfigHash)
		delete(annotations, AnnotationAuthFileHash)
	}
	spec := &deployment.Spec.Template.Spec
	spec.InitContainers = append(spec.InitContainers, agentContainer(input.Owner, agentImage, desiredName, true))
	for i := range spec.Containers {
		if spec.Containers[i].Name == "pgbouncer" {
			spec.Containers[i] = writerPgBouncerContainer(spec.Containers[i])
		}
	}
	spec.Containers = append(spec.Containers, agentContainer(input.Owner, agentImage, desiredName, false))
	spec.Volumes = writerVolumes(input.Owner, spec.Volumes)
	applyAgentConfigurationHash(deployment, agentConfigHash)
	return deployment
}

// ApplyAgentConfiguration updates only the agent init/sidecar portion of an
// existing agent-managed Deployment. Retention keeps a former reader's
// PgBouncer template and traffic state intact, but Smart may still need to
// roll that Deployment before its scheduled deletion.
func ApplyAgentConfiguration(deployment *appsv1.Deployment, owner *v1alpha1.PgBouncerAurora, agentImage, desiredConfigMap, agentConfigHash string) {
	if deployment == nil {
		return
	}
	spec := &deployment.Spec.Template.Spec
	setNamedContainer(&spec.InitContainers, agentContainer(owner, agentImage, desiredConfigMap, true))
	setNamedContainer(&spec.Containers, agentContainer(owner, agentImage, desiredConfigMap, false))
	spec.Volumes = writerVolumes(owner, spec.Volumes)
	applyAgentConfigurationHash(deployment, agentConfigHash)
}

// PreserveAgentConfiguration copies the live agent-specific template fields
// into a new render. It is used for None and unselected Smart Deployments so a
// routine topology/config reconcile cannot bypass the upgrade plan.
func PreserveAgentConfiguration(target, existing *appsv1.Deployment) {
	if target == nil || existing == nil {
		return
	}
	preserveNamedContainer(&target.Spec.Template.Spec.InitContainers, existing.Spec.Template.Spec.InitContainers, "agent-init")
	preserveNamedContainer(&target.Spec.Template.Spec.Containers, existing.Spec.Template.Spec.Containers, "agent")
	preserveAgentVolumes(&target.Spec.Template.Spec.Volumes, existing.Spec.Template.Spec.Volumes)
	preserveAgentConfigurationAnnotation(&target.Annotations, existing.Annotations)
	preserveAgentConfigurationAnnotation(&target.Spec.Template.Annotations, existing.Spec.Template.Annotations)
}

func preserveNamedContainer(target *[]corev1.Container, existing []corev1.Container, name string) {
	for _, container := range existing {
		if container.Name != name {
			continue
		}
		setNamedContainer(target, container)
		return
	}
}

func preserveAgentVolumes(target *[]corev1.Volume, existing []corev1.Volume) {
	for _, name := range []string{writerGeneratedVolume, writerSocketVolume, writerManagerVolume, writerAppAuthVolume} {
		for _, volume := range existing {
			if volume.Name != name {
				continue
			}
			setNamedVolume(target, volume)
			break
		}
	}
}

func setNamedVolume(volumes *[]corev1.Volume, desired corev1.Volume) {
	for i := range *volumes {
		if (*volumes)[i].Name == desired.Name {
			(*volumes)[i] = desired
			return
		}
	}
	*volumes = append(*volumes, desired)
}

func preserveAgentConfigurationAnnotation(target *map[string]string, existing map[string]string) {
	if existing[AnnotationAgentConfigHash] == "" {
		delete(*target, AnnotationAgentConfigHash)
		return
	}
	if *target == nil {
		*target = map[string]string{}
	}
	(*target)[AnnotationAgentConfigHash] = existing[AnnotationAgentConfigHash]
}

func setNamedContainer(containers *[]corev1.Container, desired corev1.Container) {
	for i := range *containers {
		if (*containers)[i].Name == desired.Name {
			(*containers)[i] = desired
			return
		}
	}
	*containers = append(*containers, desired)
}

// AgentConfigurationHash fingerprints the init/sidecar containers and every
// volume source they own. It intentionally excludes desired ConfigMap contents
// and generation: those are applied in place and must never roll the Pod.
func AgentConfigurationHash(owner *v1alpha1.PgBouncerAurora, agentImage, desiredConfigMap string) string {
	payload, err := json.Marshal(struct {
		ContractVersion int                `json:"contractVersion"`
		Containers      []corev1.Container `json:"containers"`
		Volumes         []corev1.Volume    `json:"volumes"`
	}{
		ContractVersion: contract.CurrentContractVersion,
		Containers: []corev1.Container{
			agentContainer(owner, agentImage, desiredConfigMap, true),
			agentContainer(owner, agentImage, desiredConfigMap, false),
		},
		Volumes: writerVolumes(owner, nil),
	})
	if err != nil {
		// corev1.Container is JSON-serializable. Keep a deterministic, minimal
		// fallback if a future Kubernetes field becomes unsupported.
		return hashString(fmt.Sprintf("%d\x00%s\x00%s", contract.CurrentContractVersion, agentImage, desiredConfigMap))
	}
	return hashString(string(payload))
}

func applyAgentConfigurationHash(deployment *appsv1.Deployment, value string) {
	if value == "" {
		return
	}
	if deployment.Annotations == nil {
		deployment.Annotations = map[string]string{}
	}
	if deployment.Spec.Template.Annotations == nil {
		deployment.Spec.Template.Annotations = map[string]string{}
	}
	deployment.Annotations[AnnotationAgentConfigHash] = value
	deployment.Spec.Template.Annotations[AnnotationAgentConfigHash] = value
}

// writerPgBouncerContainer adapts the shared PgBouncer container to the
// agent-managed layout: config comes from the generated emptyDir instead of
// a ConfigMap mount, and the admin unix socket directory is shared.
func writerPgBouncerContainer(container corev1.Container) corev1.Container {
	container.Command = []string{"pgbouncer", WriterGeneratedINIPath}
	mounts := make([]corev1.VolumeMount, 0, len(container.VolumeMounts)+2)
	for _, mount := range container.VolumeMounts {
		if mount.Name == "config" || mount.Name == "auth-file" {
			continue
		}
		mounts = append(mounts, mount)
	}
	mounts = append(mounts,
		corev1.VolumeMount{Name: writerGeneratedVolume, MountPath: "/etc/pgbouncer/generated"},
		corev1.VolumeMount{Name: writerSocketVolume, MountPath: WriterSocketDir},
	)
	container.VolumeMounts = mounts
	return container
}

// AgentContainerImage returns the image of the agent sidecar container in a
// rendered or live PgBouncer deployment, or "" if there is none. It lets the
// upgrade policy read the image a deployment is currently running.
func AgentContainerImage(deployment *appsv1.Deployment) string {
	if deployment == nil {
		return ""
	}
	for _, container := range deployment.Spec.Template.Spec.Containers {
		if container.Name == "agent" {
			return container.Image
		}
	}
	return ""
}

func agentContainer(owner *v1alpha1.PgBouncerAurora, agentImage string, desiredConfigMap string, initMode bool) corev1.Container {
	args := []string{
		"--desired-configmap=" + desiredConfigMap,
		"--pgbouncer-ini=" + WriterGeneratedINIPath,
		"--userlist=" + WriterGeneratedAuthPath,
		"--manager-secret-dir=" + writerManagerMountPath,
		"--app-userlist-file=" + writerAppAuthMountPath + "/userlist.txt",
	}
	container := corev1.Container{
		Image:           agentImage,
		ImagePullPolicy: corev1.PullIfNotPresent,
		Env: []corev1.EnvVar{
			{Name: "POD_NAMESPACE", ValueFrom: &corev1.EnvVarSource{FieldRef: &corev1.ObjectFieldSelector{FieldPath: "metadata.namespace"}}},
			{Name: "POD_NAME", ValueFrom: &corev1.EnvVarSource{FieldRef: &corev1.ObjectFieldSelector{FieldPath: "metadata.name"}}},
		},
		VolumeMounts: []corev1.VolumeMount{
			{Name: writerGeneratedVolume, MountPath: "/etc/pgbouncer/generated"},
			{Name: writerManagerVolume, MountPath: writerManagerMountPath, ReadOnly: true},
			{Name: writerAppAuthVolume, MountPath: writerAppAuthMountPath, ReadOnly: true},
		},
	}
	if initMode {
		container.Name = "agent-init"
		container.Command = append([]string{"/agent", "--mode=init"}, args...)
		return container
	}
	container.Name = "agent"
	container.Command = append([]string{"/agent", "--mode=run",
		"--admin-socket-dir=" + WriterSocketDir,
		fmt.Sprintf("--admin-port=%d", ListenPort(owner.Spec)),
		"--ack=pod-annotation",
		fmt.Sprintf("--ready-addr=:%d", agentReadyPort),
		"--log-format=json"}, args...)
	container.VolumeMounts = append(container.VolumeMounts,
		corev1.VolumeMount{Name: writerSocketVolume, MountPath: WriterSocketDir})
	container.ReadinessProbe = &corev1.Probe{
		ProbeHandler: corev1.ProbeHandler{
			HTTPGet: &corev1.HTTPGetAction{Path: "/readyz", Port: intstr.FromInt(agentReadyPort)},
		},
		PeriodSeconds:  3,
		TimeoutSeconds: 2,
	}
	return container
}

func writerVolumes(owner *v1alpha1.PgBouncerAurora, userVolumes []corev1.Volume) []corev1.Volume {
	volumes := make([]corev1.Volume, 0, len(userVolumes))
	for _, volume := range userVolumes {
		if volume.Name == "config" || volume.Name == "auth-file" {
			continue
		}
		volumes = append(volumes, volume)
	}
	return mergeVolumes([]corev1.Volume{
		corev1.Volume{Name: writerGeneratedVolume, VolumeSource: corev1.VolumeSource{EmptyDir: &corev1.EmptyDirVolumeSource{}}},
		corev1.Volume{Name: writerSocketVolume, VolumeSource: corev1.VolumeSource{EmptyDir: &corev1.EmptyDirVolumeSource{}}},
		corev1.Volume{Name: writerManagerVolume, VolumeSource: corev1.VolumeSource{Secret: &corev1.SecretVolumeSource{SecretName: owner.Spec.Secrets.Manager}}},
		corev1.Volume{Name: writerAppAuthVolume, VolumeSource: corev1.VolumeSource{Secret: &corev1.SecretVolumeSource{SecretName: owner.Spec.Secrets.User}}},
	}, volumes)
}
