package runtime

import (
	"context"
	"strconv"
	"strings"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	v1alpha1 "github.com/case-88/pgbouncer-aurora-operator/api/v1alpha1"
	"github.com/case-88/pgbouncer-aurora-operator/internal/apply"
	"github.com/case-88/pgbouncer-aurora-operator/internal/contract"
	"github.com/case-88/pgbouncer-aurora-operator/internal/control"
)

// readKubernetes 는 API server 에 실제로 남은 것을 그룹별 사실로 모은다. 읽기는 informer cache 다.
// 하나라도 읽지 못하면 nil 을 돌려준다 — "조회하지 못함" 을 "없음" 으로 바꾸지 않는다.
// 지금은 ConfigMap 만 읽는다. Deployment·ReplicaSet·Pod 와 SpecAgentConfigHash 는 18단계에서 더한다.
func readKubernetes(ctx context.Context, c client.Reader, cr *v1alpha1.PgBouncerAurora, in apply.RenderInput) *control.KubernetesFacts {
	facts := &control.KubernetesFacts{Groups: make(map[control.PgBouncerGroup]control.GroupFacts, len(in.Groups))}
	for g := range in.Groups {
		facts.Groups[g] = control.GroupFacts{}
	}
	var cms corev1.ConfigMapList
	if err := c.List(ctx, &cms, client.InNamespace(cr.Namespace), client.MatchingLabels{
		apply.LabelName: apply.AppName,
		apply.LabelCR:   cr.Name,
	}); err != nil {
		return nil
	}
	for i := range cms.Items {
		cm := &cms.Items[i]
		g, ok := groupOf(cm.Labels, cm.OwnerReferences, cr)
		if !ok {
			continue
		}
		gf := facts.Groups[g]
		gf.ConfigMap, gf.SpecSettingsDigest = configMapFacts(cm, in, g)
		facts.Groups[g] = gf
	}
	return facts
}

// groupOf 는 LabelGroup 값을 그룹으로 되돌리고, ownerReferences 에 이 CR 의 UID 가 있는 객체만 받는다.
func groupOf(labels map[string]string, owners []metav1.OwnerReference, cr *v1alpha1.PgBouncerAurora) (control.PgBouncerGroup, bool) {
	v, ok := labels[apply.LabelGroup]
	if !ok {
		return control.PgBouncerGroup{}, false
	}
	g, err := control.ParseGroup(v)
	if err != nil {
		return control.PgBouncerGroup{}, false
	}
	for i := range owners {
		if owners[i].UID == cr.UID {
			return g, true
		}
	}
	return control.PgBouncerGroup{}, false
}

// configMapFacts 는 현행 key 를 해석하고 옛 key 는 게시 시각만 담는다.
// 두 번째 값은 후보 쪽 요약(SpecSettingsDigest)이다. 현행 key 가 없거나 깨졌으면 빈 문자열이다.
func configMapFacts(cm *corev1.ConfigMap, in apply.RenderInput, g control.PgBouncerGroup) (*control.ConfigMapFacts, string) {
	out := &control.ConfigMapFacts{}
	var specDigest string
	for key, raw := range cm.Data {
		v, ok := contractOfKey(key)
		if !ok {
			continue
		}
		at := publishedAt(cm.Annotations[apply.AnnotationPublished+key])
		if v != contract.Version {
			if out.Retained == nil {
				out.Retained = make(map[int32]control.RetainedKeyFacts)
			}
			out.Retained[v] = control.RetainedKeyFacts{PublishedAt: at}
			continue
		}
		d, err := contract.Decode([]byte(raw))
		if err != nil {
			out.Current = &control.PublishedFacts{Broken: true}
			continue
		}
		pub := publicationOf(d)
		out.Current = &control.PublishedFacts{
			Generation:      d.DesiredGeneration,
			Hosts:           pub.Hosts,
			Port:            pub.Port,
			Mode:            pub.Mode,
			ServerTLSMode:   pub.ServerTLSMode,
			SkipReloadAfter: d.SkipReloadAfterGeneration,
			SettingsDigest:  apply.SettingsDigest(d),
			PublishedAt:     at,
		}
		// 후보 쪽 요약은 게시 쪽과 같은 Publication·같은 generation 으로 만든다. spec 에 없는 그룹이면 비운다.
		if cand, err := apply.Desired(in, g, pub, d.DesiredGeneration); err == nil {
			specDigest = apply.SettingsDigest(cand)
		}
	}
	return out, specDigest
}

// contractOfKey 는 desired.v<정수>.json 에서 Contract 번호를 꺼낸다. 그 밖의 key 는 우리 게시가 아니다.
func contractOfKey(key string) (int32, bool) {
	rest, ok := strings.CutPrefix(key, "desired.v")
	if !ok {
		return 0, false
	}
	num, ok := strings.CutSuffix(rest, ".json")
	if !ok || num == "" || (len(num) > 1 && num[0] == '0') {
		return 0, false
	}
	n, err := strconv.ParseInt(num, 10, 32)
	if err != nil || n < 1 {
		return 0, false
	}
	return int32(n), true
}

// publishedAt 은 RFC3339Nano 로 파싱한다. 없거나 깨졌으면 zero — control 은 시각을 모르면 회수를 건너뛴다.
func publishedAt(s string) time.Time {
	if s == "" {
		return time.Time{}
	}
	t, err := time.Parse(time.RFC3339Nano, s)
	if err != nil {
		return time.Time{}
	}
	return t
}
