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

// EnsureWorkloads converges the two Deployments and two Services to their
// rendered shape. It is pure drift correction: the rendered shape depends
// only on the CR spec, never on topology.
func EnsureWorkloads(ctx context.Context, c client.Client, cr *v1alpha1.PgBouncerAurora) error {
	for _, role := range []string{contract.RoleWriter, contract.RoleReader} {
		if err := ensureDeployment(ctx, c, cr, role); err != nil {
			return err
		}
		if err := ensureService(ctx, c, cr, role); err != nil {
			return err
		}
	}
	return nil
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

func renderDeployment(cr *v1alpha1.PgBouncerAurora, role string) *appsv1.Deployment {
	labels := roleLabels(cr, role)
	replicas := RoleReplicas(cr, role)
	agentImage := cr.Spec.Agent.Image

	configVolume := corev1.Volume{
		Name:         "config",
		VolumeSource: corev1.VolumeSource{EmptyDir: &corev1.EmptyDirVolumeSource{}},
	}
	configMount := corev1.VolumeMount{Name: "config", MountPath: "/etc/pgbouncer"}
	podEnv := []corev1.EnvVar{
		{Name: "POD_NAME", ValueFrom: &corev1.EnvVarSource{
			FieldRef: &corev1.ObjectFieldSelector{FieldPath: "metadata.name"},
		}},
		{Name: "POD_NAMESPACE", ValueFrom: &corev1.EnvVarSource{
			FieldRef: &corev1.ObjectFieldSelector{FieldPath: "metadata.namespace"},
		}},
		{Name: "ROLE", Value: role},
		{Name: "DESIRED_CONFIGMAP", Value: RoleName(cr, role)},
		{Name: "MANAGER_SECRET", Value: cr.Spec.Secrets.Manager},
		{Name: "USER_SECRET", Value: cr.Spec.Secrets.User},
	}
	// The sidecar logs in to PgBouncer's admin database; the init container
	// only renders config and needs no admin password. The password comes
	// from the manager Secret (which already carries the machine accounts).
	agentEnv := append(append([]corev1.EnvVar{}, podEnv...), corev1.EnvVar{
		Name: "PGBOUNCER_ADMIN_PASSWORD",
		ValueFrom: &corev1.EnvVarSource{SecretKeyRef: &corev1.SecretKeySelector{
			LocalObjectReference: corev1.LocalObjectReference{Name: cr.Spec.Secrets.Manager},
			Key:                  contract.SecretKeyAdminPassword,
		}},
	})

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
					Volumes:                       []corev1.Volume{configVolume},
					InitContainers: []corev1.Container{{
						Name:         "agent-init",
						Image:        agentImage,
						Args:         []string{"--init"},
						Env:          podEnv,
						VolumeMounts: []corev1.VolumeMount{configMount},
					}},
					Containers: []corev1.Container{
						{
							Name:         "pgbouncer",
							Image:        cr.Spec.PgBouncer.Image,
							VolumeMounts: []corev1.VolumeMount{configMount},
						},
						{
							Name:         "agent",
							Image:        agentImage,
							Env:          agentEnv,
							VolumeMounts: []corev1.VolumeMount{configMount},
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

func ensureDeployment(ctx context.Context, c client.Client, cr *v1alpha1.PgBouncerAurora, role string) error {
	desired := renderDeployment(cr, role)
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
