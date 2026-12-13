// §5.13 · internal/runtime · CR status ↔ control 타입 변환
//
// control 은 api 를 모르므로(§5.2) 두 방향 변환을 여기 둔다. transition·collect 는 판단 입력으로 돌아가고,
// report·conditions 는 표시다. cutoverDesired 는 status 에 wire 문자열로 고정되며 control 에는 Publication 으로 보인다.
package runtime

import (
	"time"

	"k8s.io/apimachinery/pkg/api/equality"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"github.com/case-88/pgbouncer-aurora-operator/api/v1alpha1"
	"github.com/case-88/pgbouncer-aurora-operator/internal/contract"
	"github.com/case-88/pgbouncer-aurora-operator/internal/control"
)

// ─── status → control ────────────────────────────────────────────────────────

func fromStatus(st v1alpha1.PgBouncerAuroraStatus) (*control.Cursor, control.Collect) {
	var cur *control.Cursor
	if t := st.Transition; t != nil {
		cur = &control.Cursor{
			Transition: control.TransitionKind(t.Transition), Phase: control.Phase(t.Phase), Step: control.Step(t.Step),
			Since: t.Since.Time, OpenedAt: t.OpenedAt.Time, Exit: control.Exit(t.Exit),
		}
		if t.EndedAt != nil {
			cur.EndedAt = t.EndedAt.Time
		}
		if w := t.Payload.Writer; w != nil {
			cur.Writer = &control.WriterChangePayload{NewWriter: w.NewWriter, OldWriter: w.OldWriter, Published: receiptsFrom(w.Published)}
		}
		if b := t.Payload.BlueGreen; b != nil {
			cur.BlueGreen = &control.BlueGreenPayload{
				DeploymentIdentifier: b.DeploymentIdentifier, SourceStartGeneration: b.SourceStartGeneration, SourceStartMemberIPs: copyMap(b.SourceStartMemberIPs),
				TargetWriterEndpoint: b.TargetWriterEndpoint, TargetReaderEndpoint: b.TargetReaderEndpoint, TargetPort: b.TargetPort,
				TargetReaders: append([]string(nil), b.TargetReaders...), OneShot: b.OneShot,
				TargetIPPublished: receiptsFrom(b.TargetIPPublished), Published: receiptsFrom(b.Published),
			}
		}
	}
	var col control.Collect
	if c := st.Collect; c != nil {
		col.LastDeployment = c.LastDeployment
		if bg := c.BlueGreen; bg != nil {
			col.BlueGreen = &control.BlueGreenCollect{
				DeploymentIdentifier: bg.DeploymentIdentifier,
				Source:               control.LaneCollect{WriterEndpoint: bg.Source.WriterEndpoint, ReaderEndpoint: bg.Source.ReaderEndpoint, StartGeneration: bg.Source.StartGeneration},
				Target: control.TargetLaneCollect{WriterEndpoint: bg.Target.WriterEndpoint, ReaderEndpoint: bg.Target.ReaderEndpoint, Port: bg.Target.Port,
					Members: append([]string(nil), bg.Target.Members...), StartGeneration: bg.Target.StartGeneration},
			}
		}
		if a := c.AgentApproval; a != nil {
			col.AgentApproval = &control.AgentApproval{ID: a.ID, Source: a.Source, OccurredAt: a.OccurredAt.Time, Outcome: control.ApprovalOutcome(a.Outcome), Reason: a.Reason}
		}
		if r := c.AgentRollout; r != nil {
			ro := &control.AgentRollout{ApprovalID: r.ApprovalID, Policy: string(r.Policy), SpecImageAtApproval: r.SpecImageAtApproval, Image: r.Image, TargetContract: r.TargetContract}
			for role, s := range r.CutoverDesired {
				d, err := contract.Decode([]byte(s))
				if err != nil {
					// 이 바이너리의 Contract 와 다른 고정 바이트다. control 이 현재 근거로 다시 채우고 runtime 이 새 바이트로 덮는다.
					continue
				}
				if ro.CutoverDesired == nil {
					ro.CutoverDesired = map[control.Role]control.Publication{}
				}
				ro.CutoverDesired[control.Role(role)] = control.Publication{
					ContractVersion: d.ContractVersion, Generation: d.DesiredGeneration, Hosts: append([]string(nil), d.BackendHosts...), Port: d.BackendPort,
					Mode: control.Mode(d.ApplyMode), ServerTLSMode: d.Settings["server_tls_sslmode"], SkipReloadAfter: d.SkipReloadAfterGeneration,
				}
			}
			col.AgentRollout = ro
		}
	}
	return cur, col
}

func receiptsFrom(m map[v1alpha1.Role]v1alpha1.Receipt) map[control.Role]control.Receipt {
	if m == nil {
		return nil
	}
	out := make(map[control.Role]control.Receipt, len(m))
	for role, r := range m {
		out[control.Role(role)] = control.Receipt{
			ContractVersion: r.ContractVersion, Generation: r.Generation, Hosts: append([]string(nil), r.Hosts...), Port: r.Port,
			Mode: control.Mode(r.Mode), ServerTLSMode: r.ServerTLSMode, SkipReloadAfter: r.SkipReloadAfter, ConvergedGeneration: r.ConvergedGeneration,
		}
	}
	return out
}

// ─── control → status ────────────────────────────────────────────────────────

// toStatus 는 Decision 의 StatusOut 을 status 로 옮긴다. cutover 는 고정할 wire 문자열이고 prev 는 conditions 의 lastTransitionTime 을 잇는 데 쓴다.
func toStatus(out control.StatusOut, cutover map[control.Role]string, prev v1alpha1.PgBouncerAuroraStatus, now time.Time) v1alpha1.PgBouncerAuroraStatus {
	st := v1alpha1.PgBouncerAuroraStatus{ObservedGeneration: prev.ObservedGeneration}
	if c := out.Transition; c != nil {
		t := &v1alpha1.TransitionStatus{
			Transition: v1alpha1.TransitionKind(c.Transition), Phase: string(c.Phase), Step: string(c.Step),
			Since: metav1.NewTime(c.Since), OpenedAt: metav1.NewTime(c.OpenedAt), Exit: v1alpha1.TransitionExit(c.Exit),
		}
		if !c.EndedAt.IsZero() {
			t.EndedAt = &metav1.Time{Time: c.EndedAt}
		}
		if w := c.Writer; w != nil {
			t.Payload.Writer = &v1alpha1.WriterChangePayload{NewWriter: w.NewWriter, OldWriter: w.OldWriter, Published: receiptsTo(w.Published)}
		}
		if b := c.BlueGreen; b != nil {
			t.Payload.BlueGreen = &v1alpha1.BlueGreenPayload{
				DeploymentIdentifier: b.DeploymentIdentifier, SourceStartGeneration: b.SourceStartGeneration, SourceStartMemberIPs: copyMap(b.SourceStartMemberIPs),
				TargetWriterEndpoint: b.TargetWriterEndpoint, TargetReaderEndpoint: b.TargetReaderEndpoint, TargetPort: b.TargetPort,
				TargetReaders: append([]string(nil), b.TargetReaders...), OneShot: b.OneShot,
				TargetIPPublished: receiptsTo(b.TargetIPPublished), Published: receiptsTo(b.Published),
			}
		}
		st.Transition = t
	}
	col := out.Collect
	if col.BlueGreen != nil || col.LastDeployment != "" || col.AgentApproval != nil || col.AgentRollout != nil {
		c := &v1alpha1.CollectStatus{LastDeployment: col.LastDeployment}
		if bg := col.BlueGreen; bg != nil {
			c.BlueGreen = &v1alpha1.BlueGreenCollect{
				DeploymentIdentifier: bg.DeploymentIdentifier,
				Source:               v1alpha1.LaneCollect{WriterEndpoint: bg.Source.WriterEndpoint, ReaderEndpoint: bg.Source.ReaderEndpoint, StartGeneration: bg.Source.StartGeneration},
				Target: v1alpha1.TargetLaneCollect{WriterEndpoint: bg.Target.WriterEndpoint, ReaderEndpoint: bg.Target.ReaderEndpoint, Port: bg.Target.Port,
					Members: append([]string(nil), bg.Target.Members...), StartGeneration: bg.Target.StartGeneration},
			}
		}
		if a := col.AgentApproval; a != nil {
			c.AgentApproval = &v1alpha1.AgentApproval{ID: a.ID, Source: a.Source, OccurredAt: metav1.NewTime(a.OccurredAt), Outcome: v1alpha1.ApprovalOutcome(a.Outcome), Reason: a.Reason}
		}
		if r := col.AgentRollout; r != nil {
			ro := &v1alpha1.AgentRollout{ApprovalID: r.ApprovalID, Policy: v1alpha1.AgentUpgradePolicy(r.Policy), SpecImageAtApproval: r.SpecImageAtApproval, Image: r.Image, TargetContract: r.TargetContract}
			for role, s := range cutover {
				if ro.CutoverDesired == nil {
					ro.CutoverDesired = map[v1alpha1.Role]string{}
				}
				ro.CutoverDesired[v1alpha1.Role(role)] = s
			}
			c.AgentRollout = ro
		}
		st.Collect = c
	}
	r := out.Report
	rep := &v1alpha1.ReportStatus{Writer: r.Writer, Readers: append([]string(nil), r.Readers...), Gate: string(r.Gate), SelfResumed: append([]string(nil), r.SelfResumed...)}
	if len(r.Published) > 0 {
		rep.Published = map[v1alpha1.Role]v1alpha1.PublishedReport{}
		for role, p := range r.Published {
			rep.Published[v1alpha1.Role(role)] = v1alpha1.PublishedReport{ContractVersion: p.ContractVersion, Generation: p.Generation, Hosts: append([]string(nil), p.Hosts...), RetainedContracts: append([]int32(nil), p.RetainedContracts...)}
		}
	}
	if len(r.Health) > 0 {
		rep.Health = map[string]map[string]string{}
		for lane, m := range r.Health {
			rep.Health[string(lane)] = copyMap(m)
		}
	}
	if len(r.AckedPods) > 0 {
		rep.AckedPods = map[v1alpha1.Role][]string{}
		for role, pods := range r.AckedPods {
			rep.AckedPods[v1alpha1.Role(role)] = append([]string(nil), pods...)
		}
	}
	if m := r.Metadata; m != nil {
		mr := &v1alpha1.MetadataReport{ClusterStatus: m.ClusterStatus, BlueGreenDeployment: m.BlueGreenDeployment, BlueGreenStatus: m.BlueGreenStatus}
		for _, i := range m.Instances {
			mr.Instances = append(mr.Instances, v1alpha1.InstanceReport{Name: i.Name, Status: i.Status, IsWriter: i.IsWriter})
		}
		rep.Metadata = mr
	}
	if !r.LastObserved.IsZero() {
		rep.LastObserved = &metav1.Time{Time: r.LastObserved}
	}
	st.Report = rep

	for _, c := range out.Conditions {
		status := metav1.ConditionFalse
		if c.Status {
			status = metav1.ConditionTrue
		}
		lt := metav1.NewTime(now)
		for _, p := range prev.Conditions {
			if p.Type == c.Type && p.Status == status {
				lt = p.LastTransitionTime
			}
		}
		st.Conditions = append(st.Conditions, metav1.Condition{Type: c.Type, Status: status, Reason: c.Reason, Message: c.Message, LastTransitionTime: lt, ObservedGeneration: prev.ObservedGeneration})
	}
	return st
}

func receiptsTo(m map[control.Role]control.Receipt) map[v1alpha1.Role]v1alpha1.Receipt {
	if m == nil {
		return nil
	}
	out := make(map[v1alpha1.Role]v1alpha1.Receipt, len(m))
	for role, r := range m {
		out[v1alpha1.Role(role)] = v1alpha1.Receipt{
			ContractVersion: r.ContractVersion, Generation: r.Generation, Hosts: append([]string(nil), r.Hosts...), Port: r.Port,
			Mode: string(r.Mode), ServerTLSMode: r.ServerTLSMode, SkipReloadAfter: r.SkipReloadAfter, ConvergedGeneration: r.ConvergedGeneration,
		}
	}
	return out
}

func copyMap(m map[string]string) map[string]string {
	if m == nil {
		return nil
	}
	out := make(map[string]string, len(m))
	for k, v := range m {
		out[k] = v
	}
	return out
}

// statusEqual 은 판단 입력(transition·collect)과 표시(report·conditions)의 내용이 같은지다. lastTransitionTime 은 내용이 같으면 이어받으므로 비교에 들어간다.
// 같으면 status 를 다시 쓰지 않는다(1차: "상태 내용이 바뀌면 CR status 먼저 커밋").
func statusEqual(a, b v1alpha1.PgBouncerAuroraStatus) bool {
	a.ObservedGeneration, b.ObservedGeneration = 0, 0
	return equality.Semantic.DeepEqual(a, b)
}
