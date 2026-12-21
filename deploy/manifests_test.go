// §5.15 · 배포 manifest 테스트. 문법은 Kubernetes 타입으로 엄격 디코딩해 보고,
// Agent Pod patch 정책은 envtest API server 에 실제로 설치해 허용·거부를 본다.

package deploy

import (
	"bufio"
	"context"
	"errors"
	"io"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	admissionregistrationv1 "k8s.io/api/admissionregistration/v1"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	policyv1 "k8s.io/api/policy/v1"
	rbacv1 "k8s.io/api/rbac/v1"
	apiextensionsv1 "k8s.io/apiextensions-apiserver/pkg/apis/apiextensions/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/serializer"
	k8stypes "k8s.io/apimachinery/pkg/types"
	utilyaml "k8s.io/apimachinery/pkg/util/yaml"
	"k8s.io/client-go/kubernetes"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	"k8s.io/client-go/rest"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/envtest"
	"sigs.k8s.io/yaml"

	"github.com/case-88/pgbouncer-aurora-operator/api/v1alpha1"
	agentclient "github.com/case-88/pgbouncer-aurora-operator/internal/agent"
	"github.com/case-88/pgbouncer-aurora-operator/internal/contract"
)

func newScheme(t *testing.T) *runtime.Scheme {
	t.Helper()
	s := runtime.NewScheme()
	for _, add := range []func(*runtime.Scheme) error{clientgoscheme.AddToScheme, apiextensionsv1.AddToScheme, v1alpha1.AddToScheme} {
		if err := add(s); err != nil {
			t.Fatal(err)
		}
	}
	return s
}

// objects 는 파일의 YAML 문서를 Kubernetes 타입으로 엄격 디코딩한다. 모르는 field·중복 key 는 오류다.
func objects(t *testing.T, s *runtime.Scheme, path string) []runtime.Object {
	t.Helper()
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	dec := serializer.NewCodecFactory(s, serializer.EnableStrict).UniversalDeserializer()
	r := utilyaml.NewYAMLReader(bufio.NewReader(strings.NewReader(string(raw))))
	var out []runtime.Object
	for {
		doc, err := r.Read()
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			t.Fatalf("%s: %v", path, err)
		}
		// 주석뿐인 문서는 JSON null 이 된다
		if j, err := yaml.YAMLToJSON(doc); err != nil {
			t.Fatalf("%s: %v", path, err)
		} else if string(j) == "null" {
			continue
		}
		obj, _, err := dec.Decode(doc, nil, nil)
		if err != nil {
			t.Fatalf("%s: %v", path, err)
		}
		out = append(out, obj)
	}
	return out
}

func TestManifestsDecodeStrictly(t *testing.T) {
	s := newScheme(t)
	files, err := filepath.Glob("*.yaml")
	if err != nil {
		t.Fatal(err)
	}
	for _, f := range files {
		if len(objects(t, s, f)) == 0 {
			t.Errorf("%s 에 객체가 없다", f)
		}
	}
}

// Manager Deployment 는 Pod Security Standards "restricted" 의 필수 항목과 복제본 분산·PDB 를 갖는다.
func TestManagerManifestIsRestrictedAndSpread(t *testing.T) {
	var pdbFound bool
	for _, obj := range objects(t, newScheme(t), "manager.yaml") {
		switch o := obj.(type) {
		case *appsv1.Deployment:
			pod := o.Spec.Template.Spec
			if pod.SecurityContext == nil || pod.SecurityContext.SeccompProfile == nil ||
				pod.SecurityContext.SeccompProfile.Type != corev1.SeccompProfileTypeRuntimeDefault {
				t.Error("Pod seccompProfile RuntimeDefault 가 없다")
			}
			for _, c := range pod.Containers {
				sc := c.SecurityContext
				if sc == nil || sc.Capabilities == nil || len(sc.Capabilities.Drop) != 1 || sc.Capabilities.Drop[0] != "ALL" {
					t.Errorf("container %s 에 capabilities drop ALL 이 없다", c.Name)
				}
				if sc == nil || sc.AllowPrivilegeEscalation == nil || *sc.AllowPrivilegeEscalation {
					t.Errorf("container %s 가 권한 상승을 막지 않는다", c.Name)
				}
				// container 값이 있으면 그것이, 없으면 Pod 값이 적용된다.
				nonRoot := pod.SecurityContext != nil && ptr.Deref(pod.SecurityContext.RunAsNonRoot, false)
				if sc != nil && sc.RunAsNonRoot != nil {
					nonRoot = *sc.RunAsNonRoot
				}
				if !nonRoot {
					t.Errorf("container %s 에 runAsNonRoot true 가 적용되지 않는다", c.Name)
				}
			}
			if !spreadsAcrossNodes(t, pod.Affinity, o.Spec.Template.Labels) {
				t.Error("Manager Pod 를 노드별로 나누는 podAntiAffinity 항이 없다")
			}
		case *policyv1.PodDisruptionBudget:
			pdbFound = o.Spec.MinAvailable != nil && o.Spec.MinAvailable.IntValue() == 1
		}
	}
	if !pdbFound {
		t.Error("minAvailable 1 인 Manager PDB 가 없다")
	}
}

// spreadsAcrossNodes 는 podAntiAffinity 에 topologyKey 가 kubernetes.io/hostname 이고 selector 가 podLabels 를 고르는 항이 있는지다.
func spreadsAcrossNodes(t *testing.T, affinity *corev1.Affinity, podLabels map[string]string) bool {
	t.Helper()
	if affinity == nil || affinity.PodAntiAffinity == nil {
		return false
	}
	anti := affinity.PodAntiAffinity
	terms := append([]corev1.PodAffinityTerm(nil), anti.RequiredDuringSchedulingIgnoredDuringExecution...)
	for _, weighted := range anti.PreferredDuringSchedulingIgnoredDuringExecution {
		terms = append(terms, weighted.PodAffinityTerm)
	}
	for _, term := range terms {
		selector, err := metav1.LabelSelectorAsSelector(term.LabelSelector)
		if err != nil {
			t.Fatal(err)
		}
		if term.TopologyKey == corev1.LabelHostname && selector.Matches(labels.Set(podLabels)) {
			return true
		}
	}
	return false
}

// Agent ServiceAccount의 ConfigMap watch와 자기 Pod의 annotation patch를 실제 권한으로 확인한다.
func TestAgentPodPatchPolicy(t *testing.T) {
	if os.Getenv("KUBEBUILDER_ASSETS") == "" {
		t.Skip("KUBEBUILDER_ASSETS 가 없다")
	}
	env := &envtest.Environment{}
	cfg, err := env.Start()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = env.Stop() })
	ctx := context.Background()
	admin := kubernetes.NewForConfigOrDie(cfg)
	s := newScheme(t)

	for _, obj := range objects(t, s, "agent-admission-policy.yaml") {
		switch o := obj.(type) {
		case *admissionregistrationv1.ValidatingAdmissionPolicy:
			if _, err := admin.AdmissionregistrationV1().ValidatingAdmissionPolicies().Create(ctx, o, metav1.CreateOptions{}); err != nil {
				t.Fatal(err)
			}
		case *admissionregistrationv1.ValidatingAdmissionPolicyBinding:
			if _, err := admin.AdmissionregistrationV1().ValidatingAdmissionPolicyBindings().Create(ctx, o, metav1.CreateOptions{}); err != nil {
				t.Fatal(err)
			}
		}
	}

	const ns = "db"
	if _, err := admin.CoreV1().Namespaces().Create(ctx, &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: ns}}, metav1.CreateOptions{}); err != nil {
		t.Fatal(err)
	}
	for _, obj := range objects(t, s, "agent-rbac.yaml") {
		var err error
		switch o := obj.(type) {
		case *corev1.ServiceAccount:
			_, err = admin.CoreV1().ServiceAccounts(ns).Create(ctx, o, metav1.CreateOptions{})
		case *rbacv1.Role:
			_, err = admin.RbacV1().Roles(ns).Create(ctx, o, metav1.CreateOptions{})
		case *rbacv1.RoleBinding:
			o.Subjects[0].Namespace = ns
			_, err = admin.RbacV1().RoleBindings(ns).Create(ctx, o, metav1.CreateOptions{})
		}
		if err != nil {
			t.Fatal(err)
		}
	}
	for _, name := range []string{"self", "other"} {
		pod := &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: ns,
				Labels:      map[string]string{"pgbouncer-aurora.io/traffic": "on"},
				Annotations: map[string]string{"user/note": "x"}},
			Spec: corev1.PodSpec{
				ServiceAccountName:           contract.AgentServiceAccount,
				AutomountServiceAccountToken: ptr.To(false),
				Containers:                   []corev1.Container{{Name: "pgbouncer", Image: "pgbouncer:1.25.2"}},
			},
		}
		if _, err := admin.CoreV1().Pods(ns).Create(ctx, pod, metav1.CreateOptions{}); err != nil {
			t.Fatal(err)
		}
	}

	// Pod "self" 에 묶인 Agent token 을 흉내 낸다. 묶인 token 은 extra 에 Pod 이름을 싣는다.
	agentCfg := rest.CopyConfig(cfg)
	agentCfg.Impersonate = rest.ImpersonationConfig{
		UserName: "system:serviceaccount:" + ns + ":" + contract.AgentServiceAccount,
		Extra:    map[string][]string{"authentication.kubernetes.io/pod-name": {"self"}},
	}
	agent := kubernetes.NewForConfigOrDie(agentCfg)
	patch := func(pod, body string) error {
		_, err := agent.CoreV1().Pods(ns).Patch(ctx, pod, k8stypes.MergePatchType, []byte(body), metav1.PatchOptions{})
		return err
	}
	ack := `{"metadata":{"annotations":{"` + contract.AnnotationAck + `":"{}"}}}`

	// 정책은 설치 뒤 조금 늦게 적용된다. 다른 Pod patch 가 정책으로 거부될 때까지 기다린다.
	deadline := time.Now().Add(30 * time.Second)
	for {
		err := patch("other", ack)
		if apierrors.IsForbidden(err) && strings.Contains(err.Error(), "bound to") {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("다른 Pod 의 annotation patch 가 정책으로 거부되지 않았다: %v", err)
		}
		_ = resetAnnotations(ctx, admin, ns, "other")
		time.Sleep(200 * time.Millisecond)
	}

	if err := patch("self", ack); err != nil {
		t.Errorf("자기 Pod 의 %s patch 가 거부됐다: %v", contract.AnnotationAck, err)
	}
	if err := patch("self", `{"metadata":{"annotations":{"`+contract.AnnotationAck+`":null}}}`); err != nil {
		t.Errorf("자기 Pod 의 %s 삭제가 거부됐다: %v", contract.AnnotationAck, err)
	}
	for _, tc := range []struct{ name, body string }{
		{"traffic label", `{"metadata":{"labels":{"pgbouncer-aurora.io/traffic":"off"}}}`},
		{"우리 것 아닌 annotation 추가", `{"metadata":{"annotations":{"user/other":"y"}}}`},
		{"우리 것 아닌 annotation 삭제", `{"metadata":{"annotations":{"user/note":null}}}`},
		{"container image", `{"spec":{"containers":[{"name":"pgbouncer","image":"evil:1"}]}}`},
	} {
		if err := patch("self", tc.body); !apierrors.IsForbidden(err) {
			t.Errorf("%s: 자기 Pod 라도 거부돼야 한다: %v", tc.name, err)
		}
	}

	// Pod 에 묶이지 않은 token(extra 없음)도 거부한다
	unbound := rest.CopyConfig(cfg)
	unbound.Impersonate = rest.ImpersonationConfig{UserName: agentCfg.Impersonate.UserName}
	if _, err := kubernetes.NewForConfigOrDie(unbound).CoreV1().Pods(ns).Patch(ctx, "self", k8stypes.MergePatchType, []byte(ack), metav1.PatchOptions{}); !apierrors.IsForbidden(err) {
		t.Errorf("Pod 에 묶이지 않은 token 의 patch 가 거부되지 않았다: %v", err)
	}

	// 다른 신원은 정책 대상이 아니다
	if _, err := admin.CoreV1().Pods(ns).Patch(ctx, "other", k8stypes.MergePatchType, []byte(`{"metadata":{"labels":{"x":"y"}}}`), metav1.PatchOptions{}); err != nil {
		t.Errorf("관리자 patch 가 거부됐다: %v", err)
	}

	t.Run("watch group configuration", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
		defer cancel()
		cms := admin.CoreV1().ConfigMaps(ns)
		cm, err := cms.Create(ctx, &corev1.ConfigMap{
			ObjectMeta: metav1.ObjectMeta{Name: "orders-reader"},
			Data:       map[string]string{"key": "initial"},
		}, metav1.CreateOptions{})
		if err != nil {
			t.Fatal(err)
		}
		// Role이 먼저 갱신돼도 이전 Agent는 GET으로 설정을 읽을 수 있어야 한다.
		legacy := kubernetes.NewForConfigOrDie(agentCfg)
		current, err := legacy.CoreV1().ConfigMaps(ns).Get(ctx, cm.Name, metav1.GetOptions{})
		if err != nil || current.Data["key"] != "initial" {
			t.Fatalf("legacy Agent could not read the initial configuration: %v", err)
		}
		k, err := agentclient.NewClientKube(agentCfg, nil)
		if err != nil {
			t.Fatal(err)
		}
		var events []string
		err = k.WatchConfigMap(ctx, ns, cm.Name, func(data map[string]string) {
			events = append(events, data["key"])
			switch len(events) {
			case 1:
				cm.Data["key"] = "updated"
				if _, err := cms.Update(ctx, cm, metav1.UpdateOptions{}); err != nil {
					t.Fatal(err)
				}
			case 2:
				if err := cms.Delete(ctx, cm.Name, metav1.DeleteOptions{}); err != nil {
					t.Fatal(err)
				}
			case 3:
				cancel()
			}
		})
		if err != nil || strings.Join(events, ",") != "initial,updated," {
			t.Fatalf("watch events=%q err=%v", events, err)
		}
	})
}

func resetAnnotations(ctx context.Context, c kubernetes.Interface, ns, pod string) error {
	_, err := c.CoreV1().Pods(ns).Patch(ctx, pod, k8stypes.MergePatchType,
		[]byte(`{"metadata":{"annotations":{"`+contract.AnnotationAck+`":null}}}`), metav1.PatchOptions{})
	return err
}

// CRD 의 status CEL 은 /status 쓰기에도 걸린다. 종류와 payload 가 어긋난 활성 transition 은 status 편집으로도 저장되지 않는다.
func TestStatusSubresourceEnforcesTransitionPayload(t *testing.T) {
	if os.Getenv("KUBEBUILDER_ASSETS") == "" {
		t.Skip("KUBEBUILDER_ASSETS 가 없다")
	}
	env := &envtest.Environment{CRDDirectoryPaths: []string{"."}, ErrorIfCRDPathMissing: true}
	cfg, err := env.Start()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = env.Stop() })
	ctx := context.Background()
	s := newScheme(t)
	c, err := client.New(cfg, client.Options{Scheme: s})
	if err != nil {
		t.Fatal(err)
	}

	var cr *v1alpha1.PgBouncerAurora
	for _, obj := range objects(t, s, "example-cr.yaml") {
		cr = obj.(*v1alpha1.PgBouncerAurora)
	}
	if err := c.Create(ctx, &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: cr.Namespace}}); err != nil {
		t.Fatal(err)
	}
	if err := c.Create(ctx, cr); err != nil {
		t.Fatal(err)
	}

	now := metav1.Now()
	cr.Status.Transition = &v1alpha1.TransitionStatus{
		Transition: v1alpha1.TransitionKindWriterChange, Phase: "Switch", Step: "Started", Since: now, OpenedAt: now,
		Payload: v1alpha1.TransitionPayload{BlueGreen: &v1alpha1.BlueGreenPayload{DeploymentIdentifier: "bgd-1"}},
	}
	if err := c.Status().Update(ctx, cr); !apierrors.IsInvalid(err) || !strings.Contains(err.Error(), "an active transition needs exactly the payload") {
		t.Fatalf("WriterChange + blueGreen payload 가 /status 에서 거부되지 않았다: %v", err)
	}

	cr.Status.Transition.Payload = v1alpha1.TransitionPayload{Writer: &v1alpha1.WriterChangePayload{NewWriter: "orders-1"}}
	if err := c.Status().Update(ctx, cr); err != nil {
		t.Fatalf("짝이 맞는 transition 이 /status 에서 거부됐다: %v", err)
	}
}
