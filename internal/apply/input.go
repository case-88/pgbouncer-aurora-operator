package apply

import (
	"fmt"
	"path"
	"sort"
	"strings"
	"time"

	corev1 "k8s.io/api/core/v1"
	policyv1 "k8s.io/api/policy/v1"
	"k8s.io/apimachinery/pkg/util/validation"

	"github.com/case-88/pgbouncer-aurora-operator/api/v1alpha1"
	"github.com/case-88/pgbouncer-aurora-operator/internal/contract"
	"github.com/case-88/pgbouncer-aurora-operator/internal/control"
	"github.com/case-88/pgbouncer-aurora-operator/internal/pgbouncer"
)

// GroupInput 은 그룹 하나의 병합 결과다. Workload·Service 는 CR 표면 그대로이고,
// Config 는 공통 → 역할 override 를 한 번 합쳐 정규화한 사용자 설정이다(operator 고정값은 여기 없다).
//
// additionalReaders 항목(v1alpha1.AdditionalReaderSpec)은 PgBouncer 설정을 받지 않는다.
// 그 항목이 주는 것은 멤버 선택(zone·include·exclude)과 대표 Service 편입, workload override 뿐이므로,
// reader 그룹의 Config 는 spec.pgbouncer.reader 에서 오고 Workload 만 항목의 override 가 위에 얹힌다.
type GroupInput struct {
	Workload v1alpha1.WorkloadSpec
	Service  v1alpha1.ServiceSpec
	Config   pgbouncer.Config
	// Zone 은 이 그룹을 붙잡을 가용 영역 이름(ap-northeast-2a)이다. 비어 있으면 고정하지 않는다.
	// spec.pgbouncer.additionalReaders.<키>.zone 에서만 오므로 기본 reader 그룹과 writer 그룹은 언제나 빈 값이다(D-89).
	Zone string
	// InReaderService 는 이 그룹이 대표 reader Service 에 편입되는가다.
	// additionalReaders 항목의 inReaderService(기본 false)에서 오고, 기본 reader 그룹은 참으로 고정이다.
	InReaderService bool
	// 아래 셋은 RuntimeSettings 다. workload 렌더와 Agent 의 INI 렌더가 같은 값을 봐야 한다.
	ListenPort int    // 정규화한 listen_port. Service 의 targetPort 와 container port 가 이 값이다
	SocketDir  string // 정규화한 unix_socket_dir. socket volume 의 mountPath 다
	SocketMode string // 정규화한 unix_socket_mode. Agent 가 INI 에 넣는다
}

// RenderInput 은 tick 2단계에서 CR 사본 하나로 만든 불변 입력이다. 만든 뒤에는 바꾸지 않는다.
type RenderInput struct {
	CR              *v1alpha1.PgBouncerAurora // informer 사본의 DeepCopy
	Groups          map[control.PgBouncerGroup]GroupInput
	ContractVersion int32 // 이 Manager 의 현행 Contract. contract.Version 을 그대로 옮긴다
}

// CRD 기본값과 같은 값의 렌더 그물이다. API server 의 defaulting 을 지난 CR 에서는 발동하지 않는다.
// 두 값이 다르면 사용자가 kubectl 로 본 값과 실제 동작이 갈리므로 CRD marker 와 같은 값을 둔다.
const (
	defaultDiscoveryPort       = 5432
	defaultDatabase            = "postgres"
	defaultSSLMode             = "require"
	defaultUnhealthyThreshold  = 3
	defaultUnhealthyAfter      = 5 * time.Second
	defaultHealthyThreshold    = 2
	defaultHealthyAfter        = 5 * time.Second
	defaultMissingThreshold    = 3
	defaultMissingAfter        = 30 * time.Second
	defaultSwitchTimeout       = 2 * time.Minute
	defaultSwitchResumeTimeout = 30 * time.Second
	defaultPodReclaimTimeout   = 5 * time.Minute
)

// operatorLabelKeys 는 사용자가 지정할 수 없는 label key 다. pgbouncer-aurora.io/ 접두사 전체도 operator 소유다.
var operatorLabelKeys = map[string]bool{
	"app.kubernetes.io/name":       true,
	"app.kubernetes.io/managed-by": true,
	"app.kubernetes.io/instance":   true,
	"app.kubernetes.io/component":  true,
}

var (
	reservedVolumes    = []string{contract.VolumeConfig, contract.VolumeManagerSecret, contract.VolumeUserSecret, contract.VolumeSocket, volumeAPIAccess}
	reservedContainers = []string{contract.ContainerPgBouncer, contract.ContainerAgent, contract.ContainerAgentInit}
)

// rejects 는 "경로: 이유" 목록을 모은다.
type rejects []string

func (r *rejects) add(p, reason string) { *r = append(*r, p+": "+reason) }

// Merge 는 CR 한 장에서 그룹별 렌더 입력을 만든다. 거부가 있어도 RenderInput 을 돌려준다.
// 거부 목록은 "경로: 이유" 를 정렬하고 인접 중복을 지운 것이다. 판단은 control 이 한다.
func Merge(cr *v1alpha1.PgBouncerAurora) (RenderInput, []string) {
	var rj rejects
	spec := &cr.Spec
	pb := &spec.PgBouncer
	common := configFromSpec(pb.Config)

	in := RenderInput{
		CR:              cr,
		Groups:          make(map[control.PgBouncerGroup]GroupInput, 2+len(pb.AdditionalReaders)),
		ContractVersion: contract.Version,
	}

	// 공통 workload 의 검증은 한 번만 한다. 그룹마다 반복하면 같은 줄이 여러 번 나온다.
	checkWorkload(&rj, "spec.pgbouncer", &pb.WorkloadSpec, spec.Secrets.User)

	roleConfigs := map[control.Role]pgbouncer.Config{}
	roleBase := func(role control.Role) (pgbouncer.Config, v1alpha1.WorkloadOverrideSpec, string) {
		if role == control.RoleWriter {
			return configFromSpec(pb.Writer.Config), pb.Writer.WorkloadOverrideSpec, "spec.pgbouncer.writer"
		}
		return configFromSpec(pb.Reader.Config), pb.Reader.WorkloadOverrideSpec, "spec.pgbouncer.reader"
	}
	merged := func(role control.Role) pgbouncer.Config {
		if c, ok := roleConfigs[role]; ok {
			return c
		}
		override, wo, prefix := roleBase(role)
		addJoined(&rj, prefix+".config", pgbouncer.ValidateOverride(override))
		checkOverride(&rj, prefix, &wo)
		c := pgbouncer.Normalize(pgbouncer.Merge(common, override))
		if err := pgbouncer.Validate(c, contract.ReservedPaths); err != nil {
			// 공통 설정만으로도 통과하면 위반은 역할 override 가 들여온 것이다. 사용자가 실제로 적은 자리를 가리킨다.
			path := "spec.pgbouncer.config"
			if pgbouncer.Validate(pgbouncer.Normalize(common), contract.ReservedPaths) == nil {
				path = prefix + ".config"
			}
			addJoined(&rj, path, err)
		}
		roleConfigs[role] = c
		return c
	}

	build := func(g control.PgBouncerGroup, item *v1alpha1.AdditionalReaderSpec) {
		cfg := merged(g.Role)
		_, roleOverride, _ := roleBase(g.Role)
		w := *pb.WorkloadSpec.DeepCopy()
		applyOverride(&w, roleOverride.DeepCopy())
		gi := GroupInput{
			Config:     cfg,
			ListenPort: pgbouncer.ListenPort(cfg),
			SocketDir:  cfg.Settings["unix_socket_dir"],
			SocketMode: cfg.Settings["unix_socket_mode"],
		}
		if g.Role == control.RoleWriter {
			gi.Service = *spec.Services.Writer.DeepCopy()
		} else {
			gi.Service = *spec.Services.Reader.DeepCopy()
			gi.InReaderService = true // 기본 reader 그룹은 대표 Service 자리 그 자체다
		}
		namePath := "metadata.name"
		if item != nil {
			prefix := "spec.pgbouncer.additionalReaders." + g.Name
			namePath = prefix
			checkOverride(&rj, prefix, &item.WorkloadOverrideSpec)
			applyOverride(&w, item.WorkloadOverrideSpec.DeepCopy())
			if item.Zone != nil {
				gi.Zone = *item.Zone
			}
			gi.InReaderService = item.InReaderService
		}
		// 그룹 이름은 Service 이름이 된다. API server 는 Service 이름을 DNS-1035 label 로만 받는다(63자 이하, 점 없음).
		if name := control.GroupName(cr.Name, g); len(validation.IsDNS1035Label(name)) > 0 {
			rj.add(namePath, fmt.Sprintf("resource name %q is not a DNS-1035 label of at most %d characters", name, validation.DNS1035LabelMaxLength))
		}
		gi.Workload = w
		checkMountOverlap(&rj, &w, gi.SocketDir)
		in.Groups[g] = gi
	}

	build(control.PgBouncerGroup{Role: control.RoleWriter}, nil)
	if pb.Reader.Enabled == nil || *pb.Reader.Enabled {
		build(control.PgBouncerGroup{Role: control.RoleReader}, nil)
	}
	keys := make([]string, 0, len(pb.AdditionalReaders))
	for k := range pb.AdditionalReaders {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	for _, k := range keys {
		item := pb.AdditionalReaders[k]
		build(control.PgBouncerGroup{Role: control.RoleReader, Name: k}, &item)
	}

	checkService(&rj, "spec.services.writer", &spec.Services.Writer)
	checkService(&rj, "spec.services.reader", &spec.Services.Reader)
	if spec.Services.Writer.TrafficDistribution != nil {
		rj.add("spec.services.writer.trafficDistribution", "only allowed on services.reader")
	}
	if r := spec.Services.Reader; r.TrafficDistribution != nil && r.InternalTrafficPolicy != nil &&
		*r.InternalTrafficPolicy == corev1.ServiceInternalTrafficPolicyLocal {
		rj.add("spec.services.reader.internalTrafficPolicy", "Local cannot be combined with trafficDistribution")
	}

	return in, rj.sorted()
}

func (r rejects) sorted() []string {
	if len(r) == 0 {
		return nil
	}
	sort.Strings(r)
	out := r[:1]
	for _, s := range r[1:] {
		if s != out[len(out)-1] {
			out = append(out, s)
		}
	}
	return out
}

// addJoined 는 errors.Join 으로 묶인 위반을 한 줄씩 펼친다.
func addJoined(rj *rejects, p string, err error) {
	if err == nil {
		return
	}
	if j, ok := err.(interface{ Unwrap() []error }); ok {
		for _, e := range j.Unwrap() {
			rj.add(p, e.Error())
		}
		return
	}
	rj.add(p, err.Error())
}

func configFromSpec(s v1alpha1.PgBouncerConfigSpec) pgbouncer.Config {
	c := pgbouncer.Config{}
	if s.PgBouncer != nil {
		c.Settings = make(pgbouncer.Section, len(s.PgBouncer))
		for k, v := range s.PgBouncer {
			c.Settings[k] = v
		}
	}
	c.Databases = entriesFromSpec(s.Databases)
	c.Users = entriesFromSpec(s.Users)
	return c
}

func entriesFromSpec(m map[string]map[string]string) map[string]pgbouncer.Section {
	if m == nil {
		return nil
	}
	out := make(map[string]pgbouncer.Section, len(m))
	for name, kv := range m {
		s := make(pgbouncer.Section, len(kv))
		for k, v := range kv {
			s[k] = v
		}
		out[name] = s
	}
	return out
}

// applyOverride 는 그룹 override 를 workload 에 얹는다.
// map 은 key 단위, pointer 는 override 가 있으면 교체, affinity·tolerations·resources·PDB 는 통째로 교체한다.
func applyOverride(w *v1alpha1.WorkloadSpec, o *v1alpha1.WorkloadOverrideSpec) {
	if o.Replicas != nil {
		w.Replicas = o.Replicas
	}
	mergeMetadata(&w.DeploymentMetadata, o.DeploymentMetadata)
	mergeMetadata(&w.PodMetadata, o.PodMetadata)
	w.NodeSelector = mergeMap(w.NodeSelector, o.NodeSelector)
	if o.Affinity != nil {
		w.Affinity = o.Affinity
	}
	if o.Tolerations != nil {
		w.Tolerations = o.Tolerations
	}
	if o.Resources != nil {
		w.Resources = *o.Resources
	}
	if o.PodDisruptionBudget != nil {
		w.PodDisruptionBudget = o.PodDisruptionBudget
	}
}

func mergeMetadata(dst *v1alpha1.TemplateMetadataSpec, over v1alpha1.TemplateMetadataSpec) {
	dst.Labels = mergeMap(dst.Labels, over.Labels)
	dst.Annotations = mergeMap(dst.Annotations, over.Annotations)
}

func mergeMap(base, over map[string]string) map[string]string {
	if len(over) == 0 {
		return base
	}
	out := make(map[string]string, len(base)+len(over))
	for k, v := range base {
		out[k] = v
	}
	for k, v := range over {
		out[k] = v
	}
	return out
}

// checkWorkload 는 공통 WorkloadSpec 에만 있는 field(volumes·sidecars·mount·strategy)와 override 와 겹치는 field 를 본다.
func checkWorkload(rj *rejects, prefix string, w *v1alpha1.WorkloadSpec, userSecret string) {
	checkMetadata(rj, prefix, w.DeploymentMetadata, w.PodMetadata)
	if w.Replicas != nil && *w.Replicas < 1 {
		rj.add(prefix+".replicas", "must be at least 1")
	}
	if w.Strategy != nil && w.Strategy.Type != "" && w.Strategy.Type != "RollingUpdate" {
		rj.add(prefix+".strategy.type", "only RollingUpdate is allowed")
	}
	checkPDB(rj, prefix+".podDisruptionBudget", w.PodDisruptionBudget)

	defined := make(map[string]bool, len(w.Volumes)+len(reservedVolumes))
	for _, v := range reservedVolumes {
		// user-secret volume 은 spec.secrets.user 가 있을 때만 렌더한다. 이름은 예약이지만 없는 volume 은 mount 할 수 없다.
		defined[v] = v != contract.VolumeUserSecret || userSecret != ""
	}
	for _, v := range w.Volumes {
		if isReserved(reservedVolumes, v.Name) {
			rj.add(prefix+".volumes."+v.Name, "reserved volume name")
		}
		if v.Projected != nil {
			for _, s := range v.Projected.Sources {
				if s.ServiceAccountToken != nil {
					// 이 Pod 의 ServiceAccount 는 Agent 의 것이다. 사용자 volume 으로 token 을 투영하면 Agent 권한이 다른 container 로 샌다.
					rj.add(prefix+".volumes."+v.Name, "service account token is reserved for the agent")
				}
			}
		}
		defined[v.Name] = true
	}
	checkMountsDefined(rj, prefix+".volumeMounts.", w.VolumeMounts, defined)
	for _, list := range []struct {
		field string
		cs    []corev1.Container
	}{{"sidecars", w.Sidecars}, {"extraInitContainers", w.ExtraInitContainers}} {
		for _, c := range list.cs {
			cp := prefix + "." + list.field + "." + c.Name
			if isReserved(reservedContainers, c.Name) {
				rj.add(cp, "reserved container name")
			}
			checkMountsDefined(rj, cp+".volumeMounts.", c.VolumeMounts, defined)
		}
	}
}

func checkOverride(rj *rejects, prefix string, o *v1alpha1.WorkloadOverrideSpec) {
	checkMetadata(rj, prefix, o.DeploymentMetadata, o.PodMetadata)
	if o.Replicas != nil && *o.Replicas < 1 {
		rj.add(prefix+".replicas", "must be at least 1")
	}
	checkPDB(rj, prefix+".podDisruptionBudget", o.PodDisruptionBudget)
}

func checkMetadata(rj *rejects, prefix string, deployment, pod v1alpha1.TemplateMetadataSpec) {
	checkLabels(rj, prefix+".deploymentMetadata.labels", deployment.Labels)
	checkLabels(rj, prefix+".podMetadata.labels", pod.Labels)
	checkAnnotations(rj, prefix+".deploymentMetadata.annotations", deployment.Annotations)
	checkAnnotations(rj, prefix+".podMetadata.annotations", pod.Annotations)
}

func checkLabels(rj *rejects, prefix string, labels map[string]string) {
	for k := range labels {
		if operatorLabelKeys[k] || strings.HasPrefix(k, LabelPrefix) {
			rj.add(prefix+"."+k, "operator-owned label")
		}
	}
}

// checkAnnotations 는 pgbouncer-aurora.io/ 접두사 annotation 을 거부한다. Agent 가 쓰는 ack·state·stats 와
// AnnotationAgentHash 가 이 자리다. 사용자가 podMetadata 로 ack 를 미리 심으면 새 Pod 가 아무것도 적용하기 전에
// 수렴으로 읽힌다.
func checkAnnotations(rj *rejects, prefix string, annotations map[string]string) {
	for k := range annotations {
		if strings.HasPrefix(k, LabelPrefix) {
			rj.add(prefix+"."+k, "operator-owned annotation")
		}
	}
}

func checkPDB(rj *rejects, p string, pdb *v1alpha1.PodDisruptionBudgetSpec) {
	if pdb == nil {
		return
	}
	if pdb.MinAvailable != nil && pdb.MaxUnavailable != nil {
		rj.add(p, "minAvailable and maxUnavailable are mutually exclusive")
	}
	if pdb.MinAvailable == nil && pdb.MaxUnavailable == nil {
		rj.add(p, "one of minAvailable or maxUnavailable is required")
	}
	if pol := pdb.UnhealthyPodEvictionPolicy; pol != nil &&
		*pol != policyv1.IfHealthyBudget && *pol != policyv1.AlwaysAllow {
		rj.add(p+".unhealthyPodEvictionPolicy", "unknown value "+string(*pol))
	}
}

func checkMountsDefined(rj *rejects, prefix string, mounts []corev1.VolumeMount, defined map[string]bool) {
	for _, m := range mounts {
		switch {
		case m.Name == volumeAPIAccess:
			// token 을 Agent 밖으로 내보내지 않는다. Pod 의 ServiceAccount 가 Agent 의 것이라 사용자 container 에 줄 token 은 없다.
			rj.add(prefix+m.Name, "agent-only volume")
		case !defined[m.Name]:
			rj.add(prefix+m.Name, "mounts undefined volume")
		}
	}
}

// checkMountOverlap 은 pgbouncer container 의 사용자 mount 가 operator 소유 경로와 겹치는지 본다.
// socket 경로는 상수가 아니라 정규화한 unix_socket_dir 이다.
func checkMountOverlap(rj *rejects, w *v1alpha1.WorkloadSpec, socketDir string) {
	owned := contract.ReservedPaths
	if socketDir != "" {
		owned = append(append(make([]string, 0, len(owned)+1), owned...), socketDir)
	}
	for _, m := range w.VolumeMounts {
		for _, o := range owned {
			if pathsOverlap(m.MountPath, o) {
				rj.add("spec.pgbouncer.volumeMounts."+m.Name, "overlaps operator-owned path "+o)
			}
		}
	}
}

func pathsOverlap(a, b string) bool {
	// 끝에 "/" 를 붙여 견준다. 루트는 path.Clean 뒤에도 "/" 라서 한 번 떼고 붙여야 "//" 가 되지 않는다.
	a = strings.TrimSuffix(path.Clean(a), "/") + "/"
	b = strings.TrimSuffix(path.Clean(b), "/") + "/"
	return strings.HasPrefix(a, b) || strings.HasPrefix(b, a)
}

func isReserved(list []string, name string) bool {
	for _, r := range list {
		if r == name {
			return true
		}
	}
	return false
}

// checkService 는 operator 소유 label 과 Service type 에 맞지 않는 field 조합을 본다. type 이 비면 ClusterIP 다.
func checkService(rj *rejects, prefix string, s *v1alpha1.ServiceSpec) {
	checkLabels(rj, prefix+".labels", s.Labels)
	t := s.Type
	if t == "" {
		t = corev1.ServiceTypeClusterIP
	}
	exposed := t == corev1.ServiceTypeNodePort || t == corev1.ServiceTypeLoadBalancer
	lb := t == corev1.ServiceTypeLoadBalancer
	if s.NodePort != nil && !exposed {
		rj.add(prefix+".nodePort", "requires type NodePort or LoadBalancer")
	}
	if s.ExternalTrafficPolicy != "" && !exposed {
		rj.add(prefix+".externalTrafficPolicy", "requires type NodePort or LoadBalancer")
	}
	// API server 는 healthCheckNodePort 를 type LoadBalancer 이고 externalTrafficPolicy 가 Local 일 때만 받는다.
	if s.HealthCheckNodePort != nil && (!lb || s.ExternalTrafficPolicy != corev1.ServiceExternalTrafficPolicyLocal) {
		rj.add(prefix+".healthCheckNodePort", "requires type LoadBalancer and externalTrafficPolicy Local")
	}
	if !lb {
		if s.LoadBalancerClass != nil {
			rj.add(prefix+".loadBalancerClass", "requires type LoadBalancer")
		}
		if len(s.LoadBalancerSourceRanges) > 0 {
			rj.add(prefix+".loadBalancerSourceRanges", "requires type LoadBalancer")
		}
		if s.AllocateLoadBalancerNodePorts != nil {
			rj.add(prefix+".allocateLoadBalancerNodePorts", "requires type LoadBalancer")
		}
	}
}

// SpecFacts 는 control 이 판단에 쓰는 값만 옮긴다. Kubernetes 타입은 넣지 않는다.
// reader 그룹 목록도 여기서 만든다 — 그룹 집합의 출처를 Merge 하나로 두기 위해서다.
func SpecFacts(in RenderInput) control.Options {
	s := &in.CR.Spec
	tp := &s.TopologyPolicy
	bg := &tp.BlueGreen
	o := control.Options{
		ClusterName:    s.Discovery.ClusterName,
		EndpointDomain: s.Discovery.EndpointDomain,
		Port:           int(s.Discovery.Port),
		Database:       orString(s.Discovery.Database, defaultDatabase),
		SSLMode:        orString(s.Discovery.SSLMode, defaultSSLMode),

		UnhealthyThreshold: orInt(tp.UnhealthyThreshold, defaultUnhealthyThreshold),
		UnhealthyAfter:     orDuration(tp.UnhealthyAfter.Duration, defaultUnhealthyAfter),
		HealthyThreshold:   orInt(tp.HealthyThreshold, defaultHealthyThreshold),
		HealthyAfter:       orDuration(tp.HealthyAfter.Duration, defaultHealthyAfter),
		MissingThreshold:   orInt(tp.MissingThreshold, defaultMissingThreshold),
		MissingAfter:       orDuration(tp.MissingAfter.Duration, defaultMissingAfter),

		WriterIsAlsoReader:       tp.WriterIsAlsoReader,
		NoHealthyReader:          control.NoHealthyReader(orString(string(tp.NoHealthyReader), string(control.NoHealthyReaderWriter))),
		DropOldWriterConnections: tp.DropOldWriterConnections,

		BlueGreenEnabled:            orBool(bg.Enabled, true),
		SwitchTimeout:               orDuration(bg.SwitchTimeout.Duration, defaultSwitchTimeout),
		SwitchResumeTimeout:         orDuration(bg.SwitchResumeTimeout.Duration, defaultSwitchResumeTimeout),
		DropBlueConnections:         orBool(bg.DropBlueConnections, true),
		SuspendBlueWriteConnections: orBool(bg.SuspendBlueWriteConnections, true),

		AgentImage:        s.Agent.Image,
		UpgradePolicy:     control.UpgradePolicy(s.Agent.UpgradePolicy),
		PodReclaimTimeout: orDuration(s.Agent.PodReclaimTimeout.Duration, defaultPodReclaimTimeout),

		ZoneNodeLabel: orString(s.PgBouncer.ZoneNodeLabel, control.DefaultZoneNodeLabel),
		ReaderGroups:  []control.ReaderGroupOptions{},
	}
	if o.Port == 0 {
		o.Port = defaultDiscoveryPort
	}
	if o.UpgradePolicy == "" {
		o.UpgradePolicy = control.UpgradeRollout
	}
	for _, g := range control.RoleGroups(groupKeys(in.Groups), control.RoleReader) {
		rg := control.ReaderGroupOptions{Name: g.Name, Zone: in.Groups[g].Zone}
		if g.Name != "" {
			item := s.PgBouncer.AdditionalReaders[g.Name]
			rg.Include = cloneStrings(item.Include)
			rg.Exclude = cloneStrings(item.Exclude)
			rg.NoZoneMatch = control.NoZoneMatch(item.NoZoneMatch)
		}
		o.ReaderGroups = append(o.ReaderGroups, rg)
	}
	return o
}

// Describe 는 거부 목록의 로그·event 용 한 줄이다. 거부가 없으면 빈 문자열이다.
func Describe(rejects []string) string {
	if len(rejects) == 0 {
		return ""
	}
	return fmt.Sprintf("spec rejected (%d): %s", len(rejects), strings.Join(rejects, "; "))
}

func groupKeys[V any](m map[control.PgBouncerGroup]V) []control.PgBouncerGroup {
	out := make([]control.PgBouncerGroup, 0, len(m))
	for g := range m {
		out = append(out, g)
	}
	return out
}

func cloneStrings(s []string) []string {
	if s == nil {
		return nil
	}
	return append([]string(nil), s...)
}

func orString(v, def string) string {
	if v == "" {
		return def
	}
	return v
}

func orInt(v int32, def int) int {
	if v == 0 {
		return def
	}
	return int(v)
}

func orDuration(v, def time.Duration) time.Duration {
	if v == 0 {
		return def
	}
	return v
}

func orBool(v *bool, def bool) bool {
	if v == nil {
		return def
	}
	return *v
}
