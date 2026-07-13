// The two fixed Deployments, their Services, and Secrets: rendering and
// create-or-update drift. Topology changes never touch these — a rollout
// happens only for pod-spec changes (images, resources, probes).
package apply

import (
	"context"
	"fmt"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/equality"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"

	v1alpha1 "github.com/case-88/pgbouncer-aurora-operator/api/v1alpha1"
	"github.com/case-88/pgbouncer-aurora-operator/internal/contract"
	"github.com/case-88/pgbouncer-aurora-operator/internal/control"
)

// Fixed label keys. Service selectors use exactly these two labels and
// never change with topology.
const (
	LabelCluster = "pgbouncer-aurora.io/cluster"
	LabelRole    = "pgbouncer-aurora.io/role"
)

func roleLabels(cr *v1alpha1.PgBouncerAurora, role string) map[string]string {
	return map[string]string{
		LabelCluster: cr.Name,
		LabelRole:    role,
	}
}

// EnsureWorkloads converges the two Deployments and two Services to control's
// rendered shape. Topology never chooses an image: the plan carries the exact
// observed-or-authorized agent image pair for each fixed role.
func EnsureWorkloads(ctx context.Context, c client.Client, cr *v1alpha1.PgBouncerAurora, plan control.WorkloadPlan) error {
	for _, role := range []string{contract.RoleWriter, contract.RoleReader} {
		if err := ensureDeployment(ctx, c, cr, role, workloadIntent(plan, role)); err != nil {
			return err
		}
		if err := ensureService(ctx, c, cr, role); err != nil {
			return err
		}
	}
	return nil
}

// EnsureAgentImages is the contract-freeze recovery path for an already
// authorized agent upgrade. Unlike EnsureWorkloads it never renders the full
// template, creates a missing Deployment, or touches a Service: it patches
// only the existing agent-init and agent container image fields.
func EnsureAgentImages(ctx context.Context, c client.Client, cr *v1alpha1.PgBouncerAurora, plan control.WorkloadPlan) error {
	for _, role := range []string{contract.RoleWriter, contract.RoleReader} {
		current := &appsv1.Deployment{}
		err := c.Get(ctx, types.NamespacedName{Namespace: cr.Namespace, Name: RoleName(cr, role)}, current)
		if apierrors.IsNotFound(err) {
			continue
		}
		if err != nil {
			return fmt.Errorf("read deployment %s: %w", RoleName(cr, role), err)
		}
		intent := workloadIntent(plan, role)
		changed := setContainerImage(current.Spec.Template.Spec.InitContainers, "agent-init", intent.AgentInitImage)
		changed = setContainerImage(current.Spec.Template.Spec.Containers, "agent", intent.AgentSidecarImage) || changed
		if changed {
			if err := c.Update(ctx, current); err != nil {
				return fmt.Errorf("update agent images for deployment %s: %w", current.Name, err)
			}
		}
	}
	return nil
}

func setContainerImage(containers []corev1.Container, name, image string) bool {
	if image == "" {
		return false
	}
	for i := range containers {
		if containers[i].Name == name && containers[i].Image != image {
			containers[i].Image = image
			return true
		}
	}
	return false
}

// RoleReplicas resolves one role's replica count: role override first,
// then the common count, then one.
func RoleReplicas(cr *v1alpha1.PgBouncerAurora, role string) int32 {
	override := cr.Spec.PgBouncer.Writer.Replicas
	if role == contract.RoleReader {
		override = cr.Spec.PgBouncer.Reader.Replicas
	}
	if override != nil {
		return *override
	}
	if cr.Spec.PgBouncer.Replicas != nil {
		return *cr.Spec.PgBouncer.Replicas
	}
	return 1
}

func renderDeployment(cr *v1alpha1.PgBouncerAurora, role string, intent control.RoleWorkloadIntent) *appsv1.Deployment {
	labels := roleLabels(cr, role)
	replicas := RoleReplicas(cr, role)

	configVolume := corev1.Volume{
		Name:         "config",
		VolumeSource: corev1.VolumeSource{EmptyDir: &corev1.EmptyDirVolumeSource{}},
	}
	// The two Secrets are MOUNTED, not read via the API: kubelet syncs
	// rotations to the files, so there is no per-Pod Secret API load at scale
	// and the agent reads local flat-key files (plan §5.5 Agent I/O).
	managerVolume := corev1.Volume{
		Name:         "manager-secret",
		VolumeSource: corev1.VolumeSource{Secret: &corev1.SecretVolumeSource{SecretName: cr.Spec.Secrets.Manager}},
	}
	userVolume := corev1.Volume{
		Name:         "user-secret",
		VolumeSource: corev1.VolumeSource{Secret: &corev1.SecretVolumeSource{SecretName: cr.Spec.Secrets.User}},
	}
	// The Unix admin socket lives on a shared emptyDir: PgBouncer opens it and
	// the sidecar connects through it (no TCP admin).
	socketVolume := corev1.Volume{
		Name:         "socket",
		VolumeSource: corev1.VolumeSource{EmptyDir: &corev1.EmptyDirVolumeSource{}},
	}
	configMount := corev1.VolumeMount{Name: "config", MountPath: "/etc/pgbouncer"}
	managerMount := corev1.VolumeMount{Name: "manager-secret", MountPath: contract.SecretMountManager, ReadOnly: true}
	userMount := corev1.VolumeMount{Name: "user-secret", MountPath: contract.SecretMountUser, ReadOnly: true}
	socketMount := corev1.VolumeMount{Name: "socket", MountPath: contract.SocketDir}
	// init renders config/userlist (config + both Secrets). The sidecar also
	// connects over the admin socket. PgBouncer reads config and opens the
	// socket.
	initMounts := []corev1.VolumeMount{configMount, managerMount, userMount}
	sidecarMounts := []corev1.VolumeMount{configMount, managerMount, userMount, socketMount}
	pgbouncerMounts := []corev1.VolumeMount{configMount, socketMount}
	podEnv := []corev1.EnvVar{
		{Name: "POD_NAME", ValueFrom: &corev1.EnvVarSource{
			FieldRef: &corev1.ObjectFieldSelector{FieldPath: "metadata.name"},
		}},
		{Name: "POD_NAMESPACE", ValueFrom: &corev1.EnvVarSource{
			FieldRef: &corev1.ObjectFieldSelector{FieldPath: "metadata.namespace"},
		}},
		{Name: "ROLE", Value: role},
		{Name: "DESIRED_CONFIGMAP", Value: RoleName(cr, role)},
	}

	return &appsv1.Deployment{
		ObjectMeta: metav1.ObjectMeta{
			Namespace: cr.Namespace,
			Name:      RoleName(cr, role),
			Labels:    labels,
		},
		Spec: appsv1.DeploymentSpec{
			Replicas: &replicas,
			Selector: &metav1.LabelSelector{MatchLabels: labels},
			Template: corev1.PodTemplateSpec{
				ObjectMeta: metav1.ObjectMeta{Labels: labels},
				Spec: corev1.PodSpec{
					ServiceAccountName:            cr.Spec.PgBouncer.ServiceAccountName,
					TerminationGracePeriodSeconds: cr.Spec.PgBouncer.TerminationGracePeriodSeconds,
					Volumes:                       []corev1.Volume{configVolume, managerVolume, userVolume, socketVolume},
					InitContainers: []corev1.Container{{
						Name:         "agent-init",
						Image:        intent.AgentInitImage,
						Args:         []string{"--init"},
						Env:          podEnv,
						VolumeMounts: initMounts,
					}},
					Containers: []corev1.Container{
						{
							Name:         "pgbouncer",
							Image:        cr.Spec.PgBouncer.Image,
							VolumeMounts: pgbouncerMounts,
						},
						{
							Name:         "agent",
							Image:        intent.AgentSidecarImage,
							Env:          podEnv,
							VolumeMounts: sidecarMounts,
						},
					},
				},
			},
		},
	}
}

func renderService(cr *v1alpha1.PgBouncerAurora, role string) *corev1.Service {
	labels := roleLabels(cr, role)
	spec := cr.Spec.Services.Writer
	if role == contract.RoleReader {
		spec = cr.Spec.Services.Reader
	}
	serviceType := corev1.ServiceType(spec.Type)
	if serviceType == "" {
		serviceType = corev1.ServiceTypeClusterIP
	}
	return &corev1.Service{
		ObjectMeta: metav1.ObjectMeta{
			Namespace: cr.Namespace,
			Name:      RoleName(cr, role),
			Labels:    labels,
		},
		Spec: corev1.ServiceSpec{
			Type:     serviceType,
			Selector: labels,
			Ports: []corev1.ServicePort{{
				Name: "pgbouncer",
				Port: 6432,
			}},
		},
	}
}

func ensureDeployment(ctx context.Context, c client.Client, cr *v1alpha1.PgBouncerAurora, role string, intent control.RoleWorkloadIntent) error {
	desired := renderDeployment(cr, role, intent)
	if err := controllerutil.SetControllerReference(cr, desired, c.Scheme()); err != nil {
		return fmt.Errorf("own deployment %s: %w", desired.Name, err)
	}
	current := &appsv1.Deployment{}
	err := c.Get(ctx, types.NamespacedName{Namespace: desired.Namespace, Name: desired.Name}, current)
	if apierrors.IsNotFound(err) {
		return c.Create(ctx, desired)
	}
	if err != nil {
		return fmt.Errorf("read deployment %s: %w", desired.Name, err)
	}
	if equality.Semantic.DeepDerivative(desired.Spec, current.Spec) {
		return nil
	}
	current.Spec = desired.Spec
	current.Labels = desired.Labels
	return c.Update(ctx, current)
}

func workloadIntent(plan control.WorkloadPlan, role string) control.RoleWorkloadIntent {
	if role == contract.RoleWriter {
		return plan.Writer
	}
	return plan.Reader
}

func ensureService(ctx context.Context, c client.Client, cr *v1alpha1.PgBouncerAurora, role string) error {
	desired := renderService(cr, role)
	if err := controllerutil.SetControllerReference(cr, desired, c.Scheme()); err != nil {
		return fmt.Errorf("own service %s: %w", desired.Name, err)
	}
	current := &corev1.Service{}
	err := c.Get(ctx, types.NamespacedName{Namespace: desired.Namespace, Name: desired.Name}, current)
	if apierrors.IsNotFound(err) {
		return c.Create(ctx, desired)
	}
	if err != nil {
		return fmt.Errorf("read service %s: %w", desired.Name, err)
	}
	if equality.Semantic.DeepDerivative(desired.Spec, current.Spec) {
		return nil
	}
	// Preserve the allocated ClusterIP on update.
	desired.Spec.ClusterIP = current.Spec.ClusterIP
	current.Spec = desired.Spec
	current.Labels = desired.Labels
	return c.Update(ctx, current)
}
