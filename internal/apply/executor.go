package apply

import (
	"context"
	"errors"
	"fmt"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/tools/record"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/case-88/pgbouncer-aurora-operator/api/v1alpha1"
	"github.com/case-88/pgbouncer-aurora-operator/internal/contract"
	"github.com/case-88/pgbouncer-aurora-operator/internal/control"
	"github.com/case-88/pgbouncer-aurora-operator/internal/observation"
)

// Clock 은 observation.Clock 과 같은 타입이다(D-45). 이 패키지는 Now 만 쓴다.
type Clock = observation.Clock

// Executor 는 Kubernetes 쓰기를 맡는다. Client 는 cmd 가 만든 Manager client 다(읽기는 informer cache).
type Executor struct {
	Client client.Client
	Clock  Clock
	// Recorder 가 nil 이면 event 를 남기지 않는다.
	Recorder record.EventRecorder
}

// ErrStale 은 status 커밋 시점에 CR 이 판단 때와 다른 객체·버전이라 쓰지 않았다는 뜻이다.
var ErrStale = errors.New("apply: CR changed since snapshot")

// ErrGenerationConflict 는 실제 key 의 generation 이 control 이 준 번호보다 앞서 있어 그 후보를 쓸 수 없다는 뜻이다.
var ErrGenerationConflict = errors.New("apply: desired generation conflict")

// Precheck 는 그룹 ConfigMap 전체를 읽기만 한다. 이름을 짐작해 Get 하지 않고 label 로 List 한다.
// 우리 그룹 표기가 아닌 label 값은 담지 않는다. 없는 그룹은 map 에 없고, 호출자는 nil 로 읽는다.
func (e Executor) Precheck(ctx context.Context, cr *v1alpha1.PgBouncerAurora) (map[control.PgBouncerGroup]*corev1.ConfigMap, error) {
	var list corev1.ConfigMapList
	if err := e.Client.List(ctx, &list, client.InNamespace(cr.Namespace),
		client.MatchingLabels{LabelName: AppName, LabelCR: cr.Name}); err != nil {
		return nil, err
	}
	out := make(map[control.PgBouncerGroup]*corev1.ConfigMap, len(list.Items))
	for i := range list.Items {
		cm := &list.Items[i]
		g, err := control.ParseGroup(cm.Labels[LabelGroup])
		// label 은 후보를 좁힐 뿐이다. 같은 label 의 사본이 있어도 그룹 이름의 객체 하나만 그 그룹의 ConfigMap 이다.
		if err != nil || cm.Name != contract.ConfigMapName(cr.Name, g.String()) {
			continue
		}
		out[g] = cm
	}
	return out, nil
}

// CommitStatus 는 판단 때 읽은 CR 사본의 uid·resourceVersion 을 조건으로 status 를 쓴다.
// 내용이 같아도 부른다 — 이 호출이 낡은 판단으로 외부 효과를 시작하지 않게 막는 문이다(D-46).
// 충돌과 부재는 ErrStale 로 감싼다. 재시도하지 않는다. 다음 tick 이 실제 CR 을 다시 읽는다.
func (e Executor) CommitStatus(ctx context.Context, cr *v1alpha1.PgBouncerAurora, status v1alpha1.PgBouncerAuroraStatus) error {
	obj := cr.DeepCopy()
	obj.Status = status
	if err := e.Client.Status().Update(ctx, obj); err != nil {
		if apierrors.IsConflict(err) || apierrors.IsNotFound(err) {
			return fmt.Errorf("%w: %v", ErrStale, err)
		}
		return err
	}
	return nil
}

// Effects 는 커밋 뒤 효과를 고정 순서로 실행한다. 첫 실패에서 멈추고 그 error 를 돌려준다.
// 성공한 앞 단계를 되돌리지 않는다. 다음 tick 의 실제 상태 비교가 그 자리를 대신한다.
//
//	1 그룹별 수렴            (18단계)
//	2 대표 reader Service    (18단계)
//	3 traffic label patch   (23단계)
//	4 사라진 그룹 정리        (23단계)
//	5 cutover 새 key 추가    (23단계)
//	6 Agent image patch     (23단계)
//	7 Desired 게시           writer → 키 정렬한 reader 그룹
//	8 cutover 옛 key 정리    (23단계)
//	9 Pod 회수               (23단계)
func (e Executor) Effects(ctx context.Context, in RenderInput, d control.Decision, cms map[control.PgBouncerGroup]*corev1.ConfigMap, cutover map[control.PgBouncerGroup][]byte) error {
	// 1~3 단계의 실패는 그 자리에서 끝내지 않는다. 끝내면 admission 거부·quota 처럼 계속되는 workload 오류 하나가
	// 모든 그룹의 Desired 게시를 막아 failover 가 영원히 나가지 않는다. 대신 남은 단계 중 Pod 모양을 바꾸지 않는
	// 게시만 내고 그 오류를 돌려준다(D-113).
	var early error
	if d.Workload {
		// 1 그룹별 수렴, 2 대표 reader Service
		if err := e.convergeGroups(ctx, in, d); err != nil {
			early = err
		} else if err := e.convergeReaderService(ctx, in); err != nil {
			early = fmt.Errorf("reader service: %w", err)
		}
	}
	// 3 traffic label. workload 권한을 보지 않는다 — 게시가 막힌 tick 에도 트래픽은 판정을 따른다
	if err := e.patchTraffic(ctx, in, d.Traffic); err != nil {
		early = errors.Join(early, err)
	}
	if early != nil {
		if err := e.publish(ctx, in, d, cms, true); err != nil {
			return errors.Join(early, err)
		}
		return early
	}
	if d.Workload {
		// 4 사라진 그룹 정리
		if err := e.deleteGroups(ctx, in); err != nil {
			return err
		}
	}
	// 5 cutover 새 key
	if err := e.addCurrentKeys(ctx, in, d, cms, cutover); err != nil {
		return err
	}
	// 6 Agent image patch. cutover 중(그룹 수렴이 돌지 않는 tick)에만
	if !d.Workload {
		if err := e.patchAgentImage(ctx, in, d.AgentImage); err != nil {
			return err
		}
	}
	// 7 Desired 게시
	if err := e.publish(ctx, in, d, cms, false); err != nil {
		return err
	}
	// 8 cutover 옛 key 정리, 9 Pod 회수
	if err := e.removeOldKeys(ctx, in, d); err != nil {
		return err
	}
	return e.reclaimPods(ctx, in.CR.Namespace, d.Reclaim)
}

// publish 는 7번이다. writer 그룹 다음 키 정렬한 reader 그룹 순서로, d.Publish 에 있는 그룹만 쓴다.
// sameShapeOnly 이면 지금 실행 중인 Pod 의 모양(listen_port·unix_socket_dir)을 바꾸지 않는 게시만 낸다. 그 두 값은
// Pod template 과 Agent marker 가 쥐고 있어, workload 를 맞추지 못한 tick 에 바꿔 게시하면 PgBouncer 가 듣는 곳과
// 어긋난다. 현행 key 가 없는 그룹(새 그룹)도 내지 않는다.
func (e Executor) publish(ctx context.Context, in RenderInput, d control.Decision, cms map[control.PgBouncerGroup]*corev1.ConfigMap, sameShapeOnly bool) error {
	for _, g := range publishOrder(d.Publish) {
		cm := cms[g]
		if cm == nil && d.HoldGroupCreate {
			continue // 새 그룹의 ConfigMap 도 그룹 생성이다. 보류 창이 끝난 뒤 만든다(§5.11 3단계)
		}
		var current []byte
		if cm != nil {
			if s, ok := cm.Data[contract.CurrentKey]; ok {
				current = []byte(s)
			}
		}
		write, desired, err := PlanPublish(in, g, d.Publish[g], current)
		if err != nil {
			return fmt.Errorf("publish %s: %w", g, err)
		}
		if !write || (sameShapeOnly && !samePodShape(desired, current)) {
			continue
		}
		if err := e.writeKey(ctx, in.CR, g, desired, cm, true); err != nil {
			return fmt.Errorf("publish %s: %w", g, err)
		}
	}
	return nil
}

// publishOrder 는 writer 그룹 다음 키 정렬한 reader 그룹이다.
func publishOrder[V any](m map[control.PgBouncerGroup]V) []control.PgBouncerGroup {
	out := make([]control.PgBouncerGroup, 0, len(m))
	writer := control.PgBouncerGroup{Role: control.RoleWriter}
	if _, ok := m[writer]; ok {
		out = append(out, writer)
	}
	for _, g := range control.SortedGroups(m) {
		if g != writer {
			out = append(out, g)
		}
	}
	return out
}

// writeKey 는 그룹 ConfigMap 의 Contract key 하나와 그 key 의 두 annotation 만 바꾼다. 다른 key 는 손대지 않는다.
// overwrite=false 면 key 가 이미 있을 때 아무것도 하지 않는다(cutover 의 새 key 추가).
func (e Executor) writeKey(ctx context.Context, cr *v1alpha1.PgBouncerAurora, g control.PgBouncerGroup, d contract.Desired, cm *corev1.ConfigMap, overwrite bool) error {
	b, err := contract.Encode(d)
	if err != nil {
		return err
	}
	return e.writeRaw(ctx, cr, g, contract.Key(d.ContractVersion), b, cm, overwrite)
}

// writeRaw 는 그룹 ConfigMap 의 key 하나와 그 두 annotation 만 쓴다. 다른 key 의 data·annotation 은 그대로 둔다.
// overwrite=false 면 key 가 이미 있을 때 아무것도 하지 않는다(cutover 의 새 key 추가).
func (e Executor) writeRaw(ctx context.Context, cr *v1alpha1.PgBouncerAurora, g control.PgBouncerGroup, key string, b []byte, cm *corev1.ConfigMap, overwrite bool) error {
	sha := SHA(b)
	at := e.Clock.Now().UTC().Format(time.RFC3339Nano)
	if cm == nil {
		obj := &corev1.ConfigMap{
			ObjectMeta: metav1.ObjectMeta{
				Name:            contract.ConfigMapName(cr.Name, g.String()),
				Namespace:       cr.Namespace,
				Labels:          GroupLabels(cr.Name, g),
				OwnerReferences: []metav1.OwnerReference{OwnerRef(cr)},
				Annotations:     map[string]string{PublishedAtAnnotation(key): at, SHAAnnotation(key): sha},
			},
			Data: map[string]string{key: string(b)},
		}
		return e.Client.Create(ctx, obj)
	}
	if !ownedBy(cm, cr) {
		return fmt.Errorf("configmap %s/%s is not owned by %s", cm.Namespace, cm.Name, cr.UID)
	}
	if _, ok := cm.Data[key]; ok && !overwrite {
		return nil
	}
	obj := cm.DeepCopy() // Data·Annotations 까지 깊이 복사한다
	if obj.Data == nil {
		obj.Data = map[string]string{}
	}
	obj.Data[key] = string(b)
	if obj.Annotations == nil {
		obj.Annotations = map[string]string{}
	}
	obj.Annotations[PublishedAtAnnotation(key)] = at
	obj.Annotations[SHAAnnotation(key)] = sha
	return e.Client.Update(ctx, obj)
}

// podShapeKeys 는 Pod template·Agent marker 가 고정하는 PgBouncer 설정이다(D-103).
var podShapeKeys = [...]string{"listen_port", "unix_socket_dir"}

// samePodShape 는 현행 게시와 새 게시가 Pod 모양에서 같은가다. 현행이 없거나 깨졌으면 false 다.
func samePodShape(next contract.Desired, current []byte) bool {
	if len(current) == 0 {
		return false
	}
	cur, err := contract.Decode(current)
	if err != nil {
		return false
	}
	for _, k := range podShapeKeys {
		if cur.Settings[k] != next.Settings[k] {
			return false
		}
	}
	return true
}
