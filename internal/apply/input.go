// §5.12 · internal/apply · RenderInput: 한 CR 버전에서 한 번 병합·검증한 실행 입력
//
// runtime 이 tick 2단계에서 Merge 를 한 번 부르고, 결과를 control(Options)과 apply(렌더) 에 나눈다.
// 이 패키지는 CR 을 다시 읽지 않고 역할별 설정을 다시 합치지 않는다. Secret 타입을 모른다(D-06).
package apply

import (
	"fmt"
	"path"
	"sort"
	"strings"
	"time"

	corev1 "k8s.io/api/core/v1"
	policyv1 "k8s.io/api/policy/v1"

	"github.com/case-88/pgbouncer-aurora-operator/api/v1alpha1"
	"github.com/case-88/pgbouncer-aurora-operator/internal/contract"
	"github.com/case-88/pgbouncer-aurora-operator/internal/control"
	"github.com/case-88/pgbouncer-aurora-operator/internal/pgbouncer"
)

// RoleInput 은 역할 하나의 병합 결과다.
type RoleInput struct {
	Workload v1alpha1.WorkloadSpec
	Service  v1alpha1.ServiceSpec
	// Config 는 병합·정규화된 사용자 PgBouncer 설정이다. operator 고정값은 없다.
	Config pgbouncer.Config
	// ListenPort·SocketDir·SocketMode 는 workload 와 Agent 렌더가 같은 값을 보는 RuntimeSettings 다.
	ListenPort int
	SocketDir  string
	SocketMode string
}

// RenderInput 은 tick 시작에 만든 독립 사본이다. 이후 바꾸지 않는다.
type RenderInput struct {
	CR              *v1alpha1.PgBouncerAurora // DeepCopy
	Roles           map[control.Role]RoleInput
	ContractVersion int32
}

// Merge 는 공통 → 역할 override 병합과 병합 검증을 한 번 한다. 거부 목록은 "경로: 이유" 로 정렬돼 있다.
// 거부가 있어도 RenderInput 을 돌려준다(control 이 SpecRejected 를 보고 gate 를 닫는다). 렌더는 거부가 없을 때만 부른다.
func Merge(cr *v1alpha1.PgBouncerAurora) (RenderInput, []string) {
	in := RenderInput{CR: cr.DeepCopy(), Roles: map[control.Role]RoleInput{}, ContractVersion: contract.Version}
	var rejects []string
	reject := func(p, why string) { rejects = append(rejects, p+": "+why) }
	spec := in.CR.Spec

	for _, role := range control.Roles {
		override := spec.PgBouncer.Writer
		svc := spec.Services.Writer
		if role == control.RoleReader {
			override, svc = spec.PgBouncer.Reader, spec.Services.Reader
		}
		prefix := "spec.pgbouncer." + string(role)

		// PgBouncer 설정: 공통 전용 key 검사 → 병합 → 정규화 → 소유권·형식 검증
		oc := toConfig(override.Config)
		if err := pgbouncer.ValidateOverride(oc); err != nil {
			reject(prefix+".config", err.Error())
		}
		cfg := pgbouncer.Normalize(pgbouncer.Merge(toConfig(spec.PgBouncer.Config), oc))
		if err := pgbouncer.Validate(cfg, contract.ReservedPaths); err != nil {
			reject("spec.pgbouncer.config", err.Error())
		}

		w := mergeWorkload(spec.PgBouncer.WorkloadSpec, override)
		ri := RoleInput{Workload: w, Service: svc, Config: cfg, ListenPort: pgbouncer.ListenPort(cfg), SocketDir: cfg.Settings["unix_socket_dir"], SocketMode: cfg.Settings["unix_socket_mode"]}
		validateWorkload(prefix, ri, reject)
		validateService("spec.services."+string(role), svc, reject)
		in.Roles[role] = ri
	}
	sort.Strings(rejects)
	return in, rejects
}

// toConfig 는 CR map 을 pgbouncer.Config 로 옮긴다.
func toConfig(c v1alpha1.PgBouncerConfigSpec) pgbouncer.Config {
	out := pgbouncer.Config{Settings: pgbouncer.Section(c.PgBouncer)}
	if c.Databases != nil {
		out.Databases = map[string]pgbouncer.Section{}
		for k, v := range c.Databases {
			out.Databases[k] = pgbouncer.Section(v)
		}
	}
	if c.Users != nil {
		out.Users = map[string]pgbouncer.Section{}
		for k, v := range c.Users {
			out.Users[k] = pgbouncer.Section(v)
		}
	}
	return out
}

// mergeWorkload 는 공통 workload 위에 역할 override 를 한 번 적용한다.
// map 은 key 단위, pointer 는 역할 값이 있으면 교체, resources·목록 같은 덩어리는 역할 값이 있으면 전체 교체.
func mergeWorkload(common v1alpha1.WorkloadSpec, o v1alpha1.RoleOverrideSpec) v1alpha1.WorkloadSpec {
	w := *common.DeepCopy()
	if o.Replicas != nil {
		w.Replicas = o.Replicas
	}
	w.DeploymentMetadata.Labels = mergeMap(w.DeploymentMetadata.Labels, o.DeploymentMetadata.Labels)
	w.DeploymentMetadata.Annotations = mergeMap(w.DeploymentMetadata.Annotations, o.DeploymentMetadata.Annotations)
	w.PodMetadata.Labels = mergeMap(w.PodMetadata.Labels, o.PodMetadata.Labels)
	w.PodMetadata.Annotations = mergeMap(w.PodMetadata.Annotations, o.PodMetadata.Annotations)
	w.NodeSelector = mergeMap(w.NodeSelector, o.NodeSelector)
	if o.Affinity != nil {
		w.Affinity = o.Affinity.DeepCopy()
	}
	if o.Tolerations != nil {
		w.Tolerations = append([]corev1.Toleration(nil), o.Tolerations...)
	}
	if o.Resources != nil {
		w.Resources = *o.Resources.DeepCopy()
	}
	if o.PodDisruptionBudget != nil {
		w.PodDisruptionBudget = o.PodDisruptionBudget.DeepCopy()
	}
	return w
}

func mergeMap(base, over map[string]string) map[string]string {
	if len(over) == 0 {
		return base
	}
	out := map[string]string{}
	for k, v := range base {
		out[k] = v
	}
	for k, v := range over {
		out[k] = v
	}
	return out
}

// operatorLabelOwned 는 operator 소유 label key 인지다.
func operatorLabelOwned(k string) bool {
	return strings.HasPrefix(k, LabelPrefix) || k == "app.kubernetes.io/name" || k == "app.kubernetes.io/managed-by" || k == "app.kubernetes.io/instance" || k == "app.kubernetes.io/component"
}

var (
	reservedVolumes    = map[string]bool{contract.VolumeConfig: true, contract.VolumeManagerSecret: true, contract.VolumeUserSecret: true, contract.VolumeSocket: true}
	reservedContainers = map[string]bool{contract.ContainerPgBouncer: true, contract.ContainerAgent: true, contract.ContainerAgentInit: true}
)

// validateWorkload 는 병합 뒤에만 알 수 있는 소유권·조합 오류를 모은다.
func validateWorkload(prefix string, ri RoleInput, reject func(string, string)) {
	w := ri.Workload
	for k := range w.DeploymentMetadata.Labels {
		if operatorLabelOwned(k) {
			reject(prefix+".deploymentMetadata.labels."+k, "operator-owned label")
		}
	}
	for k := range w.PodMetadata.Labels {
		if operatorLabelOwned(k) {
			reject(prefix+".podMetadata.labels."+k, "operator-owned label")
		}
	}
	defined := map[string]bool{}
	for _, v := range w.Volumes {
		if reservedVolumes[v.Name] {
			reject(prefix+".volumes."+v.Name, "reserved volume name")
		}
		defined[v.Name] = true
	}
	for _, c := range append(append([]corev1.Container{}, w.Sidecars...), w.ExtraInitContainers...) {
		if reservedContainers[c.Name] {
			reject(prefix+".containers."+c.Name, "reserved container name")
		}
		for _, m := range c.VolumeMounts {
			if !defined[m.Name] {
				reject(prefix+".containers."+c.Name+".volumeMounts."+m.Name, "mounts undefined volume")
			}
		}
	}
	reserved := append(append([]string{}, contract.ReservedPaths...), ri.SocketDir)
	for _, m := range w.VolumeMounts {
		if !defined[m.Name] {
			reject(prefix+".volumeMounts."+m.Name, "mounts undefined volume")
		}
		for _, r := range reserved {
			if pathsOverlap(m.MountPath, r) {
				reject(prefix+".volumeMounts."+m.Name, "overlaps operator-owned path "+r)
			}
		}
	}
	if w.Strategy != nil && w.Strategy.Type != "" && w.Strategy.Type != "RollingUpdate" {
		reject(prefix+".strategy.type", w.Strategy.Type+" is not allowed")
	}
	if w.Replicas != nil && *w.Replicas < 1 {
		reject(prefix+".replicas", "must be at least 1")
	}
	if p := w.PodDisruptionBudget; p != nil {
		if p.MinAvailable != nil && p.MaxUnavailable != nil {
			reject(prefix+".podDisruptionBudget", "minAvailable and maxUnavailable are mutually exclusive")
		}
		if p.UnhealthyPodEvictionPolicy != nil && *p.UnhealthyPodEvictionPolicy != policyv1.AlwaysAllow && *p.UnhealthyPodEvictionPolicy != policyv1.IfHealthyBudget {
			reject(prefix+".podDisruptionBudget.unhealthyPodEvictionPolicy", "unknown value "+string(*p.UnhealthyPodEvictionPolicy))
		}
	}
}

// validateService 는 type 과 맞지 않는 field 조합을 거부한다.
func validateService(prefix string, s v1alpha1.ServiceSpec, reject func(string, string)) {
	t := s.Type
	if t == "" {
		t = corev1.ServiceTypeClusterIP
	}
	lb := t == corev1.ServiceTypeLoadBalancer
	np := t == corev1.ServiceTypeNodePort || lb
	if s.NodePort != nil && !np {
		reject(prefix+".nodePort", "requires type NodePort or LoadBalancer")
	}
	if s.ExternalTrafficPolicy != "" && !np {
		reject(prefix+".externalTrafficPolicy", "requires type NodePort or LoadBalancer")
	}
	if s.HealthCheckNodePort != nil && !(lb && s.ExternalTrafficPolicy == corev1.ServiceExternalTrafficPolicyLocal) {
		reject(prefix+".healthCheckNodePort", "requires type LoadBalancer with externalTrafficPolicy Local")
	}
	if !lb {
		if s.LoadBalancerClass != nil {
			reject(prefix+".loadBalancerClass", "requires type LoadBalancer")
		}
		if len(s.LoadBalancerSourceRanges) > 0 {
			reject(prefix+".loadBalancerSourceRanges", "requires type LoadBalancer")
		}
		if s.AllocateLoadBalancerNodePorts != nil {
			reject(prefix+".allocateLoadBalancerNodePorts", "requires type LoadBalancer")
		}
	}
	for k := range s.Labels {
		if operatorLabelOwned(k) {
			reject(prefix+".labels."+k, "operator-owned label")
		}
	}
	if s.SessionAffinityConfig != nil && s.SessionAffinity != corev1.ServiceAffinityClientIP {
		reject(prefix+".sessionAffinityConfig", "requires sessionAffinity ClientIP")
	}
}

func pathsOverlap(a, b string) bool {
	a, b = path.Clean(a), path.Clean(b)
	return a == b || strings.HasPrefix(a, b+"/") || strings.HasPrefix(b, a+"/")
}

// SpecFacts 는 control 이 판단에 쓰는 값만 옮긴다. Kubernetes 타입은 없다.
func SpecFacts(in RenderInput) control.Options {
	s := in.CR.Spec
	tp := s.TopologyPolicy
	bg := tp.BlueGreen
	b := func(p *bool) bool { return p == nil || *p }
	o := control.Options{
		ClusterName: s.Discovery.ClusterName, EndpointDomain: s.Discovery.EndpointDomain, Port: int(s.Discovery.Port), Database: s.Discovery.Database, SSLMode: string(s.Discovery.SSLMode),
		UnhealthyThreshold: int(tp.UnhealthyThreshold), UnhealthyAfter: tp.UnhealthyAfter.Duration, HealthyThreshold: int(tp.HealthyThreshold), HealthyAfter: tp.HealthyAfter.Duration,
		MissingThreshold: int(tp.MissingThreshold), MissingAfter: tp.MissingAfter.Duration,
		WriterIsAlsoReader: tp.WriterIsAlsoReader, DropOldWriterConnections: tp.DropOldWriterConnections,
		BlueGreenEnabled: b(bg.Enabled), SwitchTimeout: bg.SwitchTimeout.Duration, SwitchResumeTimeout: bg.SwitchResumeTimeout.Duration,
		DropBlueConnections: b(bg.DropBlueConnections), SuspendBlueWriteConnections: b(bg.SuspendBlueWriteConnections),
		AgentImage: s.Agent.Image, UpgradePolicy: string(s.Agent.UpgradePolicy), PodReclaimTimeout: s.Agent.PodReclaimTimeout.Duration,
	}
	if o.Port == 0 {
		o.Port = 5432
	}
	if ri, ok := in.Roles[control.RoleWriter]; ok {
		o.UserServerTLSMode = ri.Config.Settings["server_tls_sslmode"]
	}
	if o.PodReclaimTimeout == 0 {
		o.PodReclaimTimeout = 5 * time.Minute
	}
	return o
}

// Describe 는 로그·event 용 한 줄이다.
func Describe(rejects []string) string {
	if len(rejects) == 0 {
		return ""
	}
	return fmt.Sprintf("%d rejects: %s", len(rejects), strings.Join(rejects, "; "))
}
