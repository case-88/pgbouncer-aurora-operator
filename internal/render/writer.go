package render

import (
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

// Fixed writer file layout shared between the operator's rendering and the
// agent's runtime: the agent owns these paths inside the Pod.
const (
	FixedWriterInstanceName = "writer"
	WriterGeneratedINIPath  = "/etc/pgbouncer/generated/pgbouncer.ini"
	WriterGeneratedAuthPath = "/etc/pgbouncer/generated/userlist.txt"
	WriterSocketDir         = "/var/run/pgbouncer"
)

// FixedWriterINI renders pgbouncer.ini for the fixed fixed writer. It reuses
// the regular per-instance renderer and then forces the keys the agent
// architecture depends on, which user config must not be able to break: the
// generated file paths, the local admin console accounts, and the unix
// socket the agent connects through.
func FixedWriterINI(spec v1alpha1.PgBouncerAuroraSpec, backend domain.InstanceObservation, manager contract.ManagerSecret) string {
	// Shallow-copy the spec and replace only the [pgbouncer] map, so the
	// caller's object is never mutated by the forced keys.
	forced := spec
	pgb := make(map[string]string, len(spec.PgBouncer.Config.PgBouncer)+4)
	for key, value := range spec.PgBouncer.Config.PgBouncer {
		pgb[key] = value
	}
	pgb["auth_file"] = WriterGeneratedAuthPath
	pgb["unix_socket_dir"] = WriterSocketDir
	// Merge the manager secret's admin/stats accounts into any user-provided
	// admin_users/stats_users (user entries kept first, duplicates dropped).
	if admins := mergeUsernames(pgb["admin_users"], manager.AdminUsernames()); admins != "" {
		pgb["admin_users"] = admins
	}
	if stats := mergeUsernames(pgb["stats_users"], manager.StatsUsernames()); stats != "" {
		pgb["stats_users"] = stats
	}
	forced.PgBouncer.Config.PgBouncer = pgb
	return PgBouncerINI(forced, backend)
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

// FixedWriterName is the fixed writer deployment/ConfigMap name: <cr>-writer.
func FixedWriterName(owner *v1alpha1.PgBouncerAurora) string {
	return InstanceResourceName(owner.Name, FixedWriterInstanceName)
}

// IsFixedWriterInstance reports whether an instance label names the fixed writer
// (as opposed to a per-instance Aurora reader). Per-instance live-pod membership
// code uses this to leave the fixed writer's static labels alone: the fixed
// writer shares the managed-by/cluster labels but is never in the per-instance
// plan maps.
func IsFixedWriterInstance(instanceName string) bool {
	return instanceName == FixedWriterInstanceName
}

// Fixed writer volume and mount layout. The agent renders files into the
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

// FixedWriterDeployment renders the fixed <cr>-writer deployment: the regular
// PgBouncer container plus the config-agent as init container (seed files
// before first start) and sidecar (converge on the desired ConfigMap).
//
// Unlike per-instance readers, the pod template carries no config-hash
// annotation on purpose: desired config changes must flow through the agent's
// PAUSE/RELOAD path, never through a rollout.
func FixedWriterDeployment(owner *v1alpha1.PgBouncerAurora, agentImage string) *appsv1.Deployment {
	listenPort := ListenPort(owner.Spec)
	wl := domain.EffectiveWorkload(owner.Spec.PgBouncer, FixedWriterInstanceName, true)
	labels := mergeMap(wl.Labels, baseLabels(owner.Name, FixedWriterInstanceName))
	delete(labels, LabelDbiResourceID)
	deploymentLabels := cloneMap(labels)
	// The fixed writer's membership is effectively static: always the writer,
	// always traffic-capable. Dynamic gating lives on the reader side.
	ApplyRoleTemplateLabels(deploymentLabels, labels, v1alpha1.RoleWriter, TrafficTrueValue)

	replicas := int32(1)
	if wl.Replicas != nil && *wl.Replicas > 0 {
		replicas = *wl.Replicas
	}

	spec := podSpec(owner, FixedWriterInstanceName, listenPort)
	spec.InitContainers = append(spec.InitContainers, agentContainer(owner, agentImage, FixedWriterName(owner), true))
	for i := range spec.Containers {
		if spec.Containers[i].Name == "pgbouncer" {
			spec.Containers[i] = writerPgBouncerContainer(spec.Containers[i])
		}
	}
	spec.Containers = append(spec.Containers, agentContainer(owner, agentImage, FixedWriterName(owner), false))
	spec.Volumes = fixedWriterVolumes(owner, spec.Volumes)

	return &appsv1.Deployment{
		ObjectMeta: metav1.ObjectMeta{
			Name:        FixedWriterName(owner),
			Namespace:   owner.Namespace,
			Labels:      deploymentLabels,
			Annotations: mergeMap(wl.Annotations, map[string]string{AnnotationClusterName: owner.Name}),
		},
		Spec: appsv1.DeploymentSpec{
			Replicas: &replicas,
			Strategy: rollingUpdateStrategy(),
			Selector: &metav1.LabelSelector{MatchLabels: baseLabels(owner.Name, FixedWriterInstanceName)},
			Template: corev1.PodTemplateSpec{
				ObjectMeta: metav1.ObjectMeta{
					Labels:      labels,
					Annotations: cloneMap(wl.Annotations),
				},
				Spec: spec,
			},
		},
	}
}

// ReaderAgentDeployment renders a per-instance reader deployment in the
// agent-managed layout: same naming, labels, and traffic machinery as the
// classic per-instance deployment, but config arrives through the desired
// ConfigMap and the agent applies it — a blue/green bulk swap or a settle
// rename never rolls the pod. Config-hash annotations are stripped for the
// same reason: config changes must flow through RELOAD, not rollouts.
func ReaderAgentDeployment(input InstanceRenderInput, agentImage string) *appsv1.Deployment {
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
	spec.Volumes = fixedWriterVolumes(input.Owner, spec.Volumes)
	return deployment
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

func fixedWriterVolumes(owner *v1alpha1.PgBouncerAurora, userVolumes []corev1.Volume) []corev1.Volume {
	volumes := make([]corev1.Volume, 0, len(userVolumes)+4)
	for _, volume := range userVolumes {
		if volume.Name == "config" || volume.Name == "auth-file" {
			continue
		}
		volumes = append(volumes, volume)
	}
	volumes = append(volumes,
		corev1.Volume{Name: writerGeneratedVolume, VolumeSource: corev1.VolumeSource{EmptyDir: &corev1.EmptyDirVolumeSource{}}},
		corev1.Volume{Name: writerSocketVolume, VolumeSource: corev1.VolumeSource{EmptyDir: &corev1.EmptyDirVolumeSource{}}},
		corev1.Volume{Name: writerManagerVolume, VolumeSource: corev1.VolumeSource{Secret: &corev1.SecretVolumeSource{SecretName: owner.Spec.Secrets.Manager}}},
		corev1.Volume{Name: writerAppAuthVolume, VolumeSource: corev1.VolumeSource{Secret: &corev1.SecretVolumeSource{SecretName: owner.Spec.Secrets.User}}},
	)
	return volumes
}
