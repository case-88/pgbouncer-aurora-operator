package apply

import (
	"maps"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"github.com/case-88/pgbouncer-aurora-operator/api/v1alpha1"
	"github.com/case-88/pgbouncer-aurora-operator/internal/control"
)

const (
	LabelPrefix        = "pgbouncer-aurora.io/"
	LabelCR            = LabelPrefix + "cr"             // 값: CR 이름
	LabelRole          = LabelPrefix + "role"           // 값: writer | reader
	LabelGroup         = LabelPrefix + "group"          // 값: g.String() = writer | reader | reader-analytics
	LabelReaderService = LabelPrefix + "reader-service" // 값: "true". 대표 reader Service 편입 표시. 비편입 그룹의 Pod 에는 이 key 가 없다
	LabelTraffic       = LabelPrefix + "traffic"        // 값: "true" 로 고정. 게이트가 살아 있는 Pod 에서만 뒤집는다
	LabelName          = "app.kubernetes.io/name"       // 값: AppName
	LabelManagedBy     = "app.kubernetes.io/managed-by" // 값: ManagedBy
	AppName            = "pgbouncer-aurora"
	ManagedBy          = "pgbouncer-aurora-operator"

	AnnotationAgentHash  = LabelPrefix + "agent-config-hash" // Pod template 에 붙는다
	AnnotationPublished  = LabelPrefix + "published-at."     // + Contract key. ConfigMap 에 붙는다
	AnnotationDesiredSHA = LabelPrefix + "sha."              // + Contract key. ConfigMap 에 붙는다
)

// SelectorLabels 는 ReplicaSet selector 와 그룹 Service selector 가 함께 쓰는 세 label 이다.
// 이 셋이 그룹의 불변 신원이다. Deployment.spec.selector 는 만든 뒤 바꿀 수 없으므로 여기에
// 게이트나 운영 label 을 얹지 않는다.
func SelectorLabels(cr string, g control.PgBouncerGroup) map[string]string {
	return map[string]string{LabelName: AppName, LabelCR: cr, LabelGroup: g.String()}
}

// GroupLabels 는 객체 metadata 의 label 이다. SelectorLabels 에 LabelManagedBy 를 더한다.
func GroupLabels(cr string, g control.PgBouncerGroup) map[string]string {
	l := SelectorLabels(cr, g)
	l[LabelManagedBy] = ManagedBy
	return l
}

// TemplateLabels 는 Pod template 이 갖는 label 전부다. GroupLabels 에 LabelRole 을 더하고,
// 편입 그룹에만 LabelReaderService="true" 를, 모든 그룹에 LabelTraffic="true" 를 더한다.
func TemplateLabels(cr string, g control.PgBouncerGroup, inReaderService bool) map[string]string {
	l := maps.Clone(GroupLabels(cr, g))
	l[LabelRole] = string(g.Role)
	l[LabelTraffic] = "true"
	if inReaderService {
		l[LabelReaderService] = "true"
	}
	return l
}

// OwnerRef 는 CR 을 가리키는 controller ownerReference 다. Controller·BlockOwnerDeletion 은 참이다.
func OwnerRef(cr *v1alpha1.PgBouncerAurora) metav1.OwnerReference {
	t := true
	return metav1.OwnerReference{
		APIVersion:         v1alpha1.GroupVersion.String(),
		Kind:               "PgBouncerAurora",
		Name:               cr.Name,
		UID:                cr.UID,
		Controller:         &t,
		BlockOwnerDeletion: &t,
	}
}

// PublishedAtAnnotation 은 key 별 게시 시각 annotation 이름이다.
func PublishedAtAnnotation(key string) string { return AnnotationPublished + key }

// SHAAnnotation 은 key 별 바이트 SHA annotation 이름이다.
func SHAAnnotation(key string) string { return AnnotationDesiredSHA + key }

// ownedBy 는 객체의 ownerReference 에 이 CR 의 UID 가 있는지다. 이름만 보고 남의 객체를 덮지 않는다.
func ownedBy(obj metav1.Object, cr *v1alpha1.PgBouncerAurora) bool {
	for _, r := range obj.GetOwnerReferences() {
		if r.UID == cr.UID {
			return true
		}
	}
	return false
}
