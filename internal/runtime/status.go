package runtime

import (
	"errors"
	"time"
	"unicode/utf8"

	"k8s.io/apimachinery/pkg/api/equality"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	v1alpha1 "github.com/case-88/pgbouncer-aurora-operator/api/v1alpha1"
	"github.com/case-88/pgbouncer-aurora-operator/internal/contract"
	"github.com/case-88/pgbouncer-aurora-operator/internal/control"
	"github.com/case-88/pgbouncer-aurora-operator/internal/observation"
)

// maxConditionMessage 는 metav1.Condition.message 의 CRD 상한(32768자)이다. 넘기면 status update 전체가 422 로 거부된다.
const maxConditionMessage = 32768

// fromStatus 는 커밋된 status 를 control 의 cursor·collect 로 되돌린다. 시각은 저장된 값 그대로 옮기고 다시 찍지 않는다.
func fromStatus(st v1alpha1.PgBouncerAuroraStatus) (*control.Cursor, control.Collect) {
	var cur *control.Cursor
	if t := st.Transition; t != nil {
		cur = &control.Cursor{
			Transition: control.TransitionKind(t.Transition),
			Phase:      control.Phase(t.Phase),
			Step:       control.Step(t.Step),
			Since:      t.Since.Time,
			OpenedAt:   t.OpenedAt.Time,
			Exit:       control.Exit(t.Exit),
		}
		if t.EndedAt != nil {
			cur.EndedAt = t.EndedAt.Time
		}
		// payload 는 한 갈래만 채운다. 둘 다 있으면 writer 를 우선하지 않고 Transition 종류가 정한다.
		switch {
		case t.Payload.Writer != nil && (cur.Transition != control.TransitionBlueGreen || t.Payload.BlueGreen == nil):
			cur.Writer = writerFromStatus(t.Payload.Writer)
		case t.Payload.BlueGreen != nil:
			cur.BlueGreen = blueGreenFromStatus(t.Payload.BlueGreen)
		}
	}
	var col control.Collect
	if c := st.Collect; c != nil {
		col.LastDeployment = c.LastDeployment
		if b := c.BlueGreen; b != nil {
			col.BlueGreen = &control.BlueGreenCollect{
				DeploymentIdentifier: b.DeploymentIdentifier,
				Source: control.LaneCollect{
					WriterEndpoint: b.Source.WriterEndpoint,
					ReaderEndpoint: b.Source.ReaderEndpoint,
					Start:          startFromStatus(b.Source.Start),
				},
				Target: control.TargetLaneCollect{
					WriterEndpoint: b.Target.WriterEndpoint,
					ReaderEndpoint: b.Target.ReaderEndpoint,
					Port:           b.Target.Port,
					Members:        cloneStrings(b.Target.Members),
					Start:          startFromStatus(b.Target.Start),
				},
			}
		}
		if a := c.AgentApproval; a != nil {
			col.AgentApproval = &control.AgentApproval{
				ID:         a.ID,
				Source:     a.Source,
				OccurredAt: a.OccurredAt.Time,
				Outcome:    control.ApprovalOutcome(a.Outcome),
				Reason:     a.Reason,
			}
		}
		if r := c.AgentRollout; r != nil {
			fixed := cutoverFromStatus(r)
			col.AgentRollout = &control.AgentRollout{
				ApprovalID:          r.ApprovalID,
				Policy:              control.UpgradePolicy(r.Policy),
				SpecImageAtApproval: r.SpecImageAtApproval,
				Image:               r.Image,
				TargetContract:      r.TargetContract,
				CutoverDesired:      fixed,
				CutoverOpaque:       len(r.CutoverDesired) > 0 && fixed == nil,
			}
		}
	}
	return cur, col
}

// cutoverFromStatus 는 현행 Contract 의 cutover 문자열만 Publication 으로 읽는다.
// 다른 Contract 이거나 하나라도 읽히지 않으면 typed map 을 비운다. 원문은 toStatus 가 이전 status 에서 잇는다.
func cutoverFromStatus(r *v1alpha1.AgentRollout) map[control.PgBouncerGroup]control.Publication {
	if len(r.CutoverDesired) == 0 || r.TargetContract != contract.Version {
		return nil
	}
	out := make(map[control.PgBouncerGroup]control.Publication, len(r.CutoverDesired))
	for k, raw := range r.CutoverDesired {
		g, err := control.ParseGroup(k)
		if err != nil {
			return nil
		}
		d, err := contract.Decode([]byte(raw))
		if err != nil {
			return nil
		}
		out[g] = publicationOf(d)
	}
	return out
}

// publicationOf 는 wire Desired 에서 control 의 게시 의도를 되살린다.
func publicationOf(d contract.Desired) control.Publication {
	return control.Publication{
		ContractVersion: d.ContractVersion,
		Generation:      d.DesiredGeneration,
		Hosts:           cloneStrings(d.BackendHosts),
		Port:            d.BackendPort,
		Mode:            control.Mode(d.ApplyMode),
		ServerTLSMode:   d.Settings["server_tls_sslmode"],
		SkipReloadAfter: d.SkipReloadAfterGeneration,
	}
}

func writerFromStatus(p *v1alpha1.WriterChangePayload) *control.WriterChangePayload {
	return &control.WriterChangePayload{
		NewWriter:       p.NewWriter,
		OldWriter:       p.OldWriter,
		Published:       receiptsFromStatus(p.Published),
		RefreshAfter:    p.RefreshAfter.Time,
		RefreshResolved: p.RefreshResolved,
	}
}

func blueGreenFromStatus(p *v1alpha1.BlueGreenPayload) *control.BlueGreenPayload {
	return &control.BlueGreenPayload{
		DeploymentIdentifier: p.DeploymentIdentifier,
		SourceStart:          startFromStatus(p.SourceStart),
		TargetWriterEndpoint: p.TargetWriterEndpoint,
		TargetReaderEndpoint: p.TargetReaderEndpoint,
		TargetPort:           p.TargetPort,
		TargetReaders:        cloneStrings(p.TargetReaders),
		OneShot:              p.OneShot,
		TargetIPPublished:    receiptsFromStatus(p.TargetIPPublished),
		Published:            receiptsFromStatus(p.Published),
		Basis:                p.Basis,
		ResumeObligation:     p.ResumeObligation,
		LastTargetStatus:     observation.SwitchStatus(p.LastTargetStatus),
	}
}

// receiptsFromStatus 는 g.String() key 를 그룹으로 되돌린다. 우리 표기가 아닌 key 는 버린다.
func receiptsFromStatus(m map[string]v1alpha1.Receipt) map[control.PgBouncerGroup]control.Receipt {
	if m == nil {
		return nil
	}
	out := make(map[control.PgBouncerGroup]control.Receipt, len(m))
	for k, r := range m {
		g, err := control.ParseGroup(k)
		if err != nil {
			continue
		}
		out[g] = control.Receipt{
			ContractVersion:     r.ContractVersion,
			Generation:          r.Generation,
			Hosts:               cloneStrings(r.Hosts),
			Port:                r.Port,
			Mode:                control.Mode(r.Mode),
			ServerTLSMode:       r.ServerTLSMode,
			SkipReloadAfter:     r.SkipReloadAfter,
			ConvergedGeneration: r.ConvergedGeneration,
		}
	}
	return out
}

func startFromStatus(s *v1alpha1.StartGeneration) *control.StartGeneration {
	if s == nil {
		return nil
	}
	return &control.StartGeneration{
		Number:     s.Number,
		ObservedAt: s.ObservedAt.Time,
		Writer:     s.Writer,
		Readers:    cloneStrings(s.Readers),
		Endpoints:  cloneMap(s.Endpoints),
		MemberIPs:  cloneMap(s.MemberIPs),
		Port:       s.Port,
	}
}

// toStatus 는 control 의 출력을 status 로 옮긴다. 그룹 map 의 key 를 g.String() 으로 바꾸는 자리는 여기 하나다.
// cutover 는 runtime 이 고정한 wire 바이트다(fixCutover). generation 은 이번 tick 이 처리한 cr.Generation 이다.
// gateReasons 는 Decision.Gate.Reasons 다. report 의 일부라 lastObserved 고정 판정(keepLastObserved)도 이것까지 견준다.
func toStatus(out control.StatusOut, gateReasons []string, cutover map[control.PgBouncerGroup][]byte, prev v1alpha1.PgBouncerAuroraStatus, generation int64, now time.Time) (v1alpha1.PgBouncerAuroraStatus, []string) {
	st := v1alpha1.PgBouncerAuroraStatus{ObservedGeneration: generation}
	if c := out.Transition; c != nil {
		t := &v1alpha1.TransitionStatus{
			Transition: v1alpha1.TransitionKind(c.Transition),
			Phase:      string(c.Phase),
			Step:       string(c.Step),
			Since:      metaTime(c.Since),
			OpenedAt:   metaTime(c.OpenedAt),
			Exit:       v1alpha1.TransitionExit(c.Exit),
		}
		if !c.EndedAt.IsZero() {
			e := metaTime(c.EndedAt)
			t.EndedAt = &e
		}
		if w := c.Writer; w != nil {
			t.Payload.Writer = &v1alpha1.WriterChangePayload{
				NewWriter:       w.NewWriter,
				OldWriter:       w.OldWriter,
				Published:       receiptsToStatus(w.Published),
				RefreshAfter:    metaTime(w.RefreshAfter),
				RefreshResolved: w.RefreshResolved,
			}
		}
		if b := c.BlueGreen; b != nil {
			t.Payload.BlueGreen = &v1alpha1.BlueGreenPayload{
				DeploymentIdentifier: b.DeploymentIdentifier,
				SourceStart:          startToStatus(b.SourceStart),
				TargetWriterEndpoint: b.TargetWriterEndpoint,
				TargetReaderEndpoint: b.TargetReaderEndpoint,
				TargetPort:           b.TargetPort,
				TargetReaders:        cloneStrings(b.TargetReaders),
				OneShot:              b.OneShot,
				TargetIPPublished:    receiptsToStatus(b.TargetIPPublished),
				Published:            receiptsToStatus(b.Published),
				Basis:                b.Basis,
				ResumeObligation:     b.ResumeObligation,
				LastTargetStatus:     string(b.LastTargetStatus),
			}
		}
		st.Transition = t
	}
	st.Collect = collectToStatus(out.Collect, cutover, prev)
	st.Report = reportToStatus(out.Report)
	if len(gateReasons) > 0 {
		st.Report.GateReasons = cloneStrings(gateReasons)
	}
	keepLastObserved(st.Report, prev.Report, now)
	var trimmed []string
	st.Conditions, trimmed = conditionsToStatus(out.Conditions, prev.Conditions, generation, now)
	return st, trimmed
}

func collectToStatus(c control.Collect, cutover map[control.PgBouncerGroup][]byte, prev v1alpha1.PgBouncerAuroraStatus) *v1alpha1.CollectStatus {
	if c.BlueGreen == nil && c.LastDeployment == "" && c.AgentApproval == nil && c.AgentRollout == nil {
		return nil
	}
	out := &v1alpha1.CollectStatus{LastDeployment: c.LastDeployment}
	if b := c.BlueGreen; b != nil {
		out.BlueGreen = &v1alpha1.BlueGreenCollect{
			DeploymentIdentifier: b.DeploymentIdentifier,
			Source: v1alpha1.LaneCollect{
				WriterEndpoint: b.Source.WriterEndpoint,
				ReaderEndpoint: b.Source.ReaderEndpoint,
				Start:          startToStatus(b.Source.Start),
			},
			Target: v1alpha1.TargetLaneCollect{
				WriterEndpoint: b.Target.WriterEndpoint,
				ReaderEndpoint: b.Target.ReaderEndpoint,
				Start:          startToStatus(b.Target.Start),
				Port:           b.Target.Port,
				Members:        cloneStrings(b.Target.Members),
			},
		}
	}
	if a := c.AgentApproval; a != nil {
		out.AgentApproval = &v1alpha1.AgentApproval{
			ID:         a.ID,
			Source:     a.Source,
			OccurredAt: metaTime(a.OccurredAt),
			Outcome:    v1alpha1.ApprovalOutcome(a.Outcome),
			Reason:     a.Reason,
		}
	}
	if r := c.AgentRollout; r != nil {
		ar := &v1alpha1.AgentRollout{
			ApprovalID:          r.ApprovalID,
			Policy:              v1alpha1.AgentUpgradePolicy(r.Policy),
			SpecImageAtApproval: r.SpecImageAtApproval,
			Image:               r.Image,
			TargetContract:      r.TargetContract,
		}
		switch {
		case len(cutover) > 0:
			ar.CutoverDesired = make(map[string]string, len(cutover))
			for g, b := range cutover {
				ar.CutoverDesired[g.String()] = string(b)
			}
		case r.CutoverOpaque:
			// 형식과 관계없이 이미 고정된 원문은 같은 승인 안에서만 보존한다.
			if p := prev.Collect; p != nil && p.AgentRollout != nil && p.AgentRollout.ApprovalID == r.ApprovalID {
				ar.CutoverDesired = cloneMap(p.AgentRollout.CutoverDesired)
			}
		}
		out.AgentRollout = ar
	}
	return out
}

func reportToStatus(r control.Report) *v1alpha1.ReportStatus {
	out := &v1alpha1.ReportStatus{
		Writer:      r.Writer,
		AckedPods:   cloneStringSlices(r.AckedPods),
		Gate:        string(r.Gate),
		SelfResumed: cloneStrings(r.SelfResumed),
	}
	if len(r.Groups) > 0 {
		out.Groups = make(map[string]v1alpha1.GroupReport, len(r.Groups))
		for k, g := range r.Groups {
			group := v1alpha1.GroupReport{
				Role:          v1alpha1.Role(g.Role),
				Name:          g.Name,
				Zone:          g.Zone,
				Hosts:         cloneStrings(g.Hosts),
				TrafficReason: g.TrafficReason,
				Deployment:    g.Deployment,
				Service:       g.Service,
			}
			if g.Role == control.RoleReader {
				group.Traffic = new(g.Traffic)
			}
			out.Groups[k] = group
		}
	}
	if len(r.Published) > 0 {
		out.Published = make(map[string]v1alpha1.PublishedReport, len(r.Published))
		for k, p := range r.Published {
			out.Published[k] = v1alpha1.PublishedReport{
				ContractVersion:   p.ContractVersion,
				Generation:        p.Generation,
				Hosts:             cloneStrings(p.Hosts),
				RetainedContracts: append([]int32(nil), p.RetainedContracts...),
			}
		}
	}
	if len(r.Health) > 0 {
		out.Health = make(map[string]map[string]string, len(r.Health))
		for lane, m := range r.Health {
			inner := make(map[string]string, len(m))
			for id, h := range m {
				inner[id] = string(h)
			}
			out.Health[string(lane)] = inner
		}
	}
	if m := r.Metadata; m != nil {
		mr := &v1alpha1.MetadataReport{
			ClusterStatus:       m.ClusterStatus,
			BlueGreenDeployment: m.BlueGreenDeployment,
			BlueGreenStatus:     m.BlueGreenStatus,
		}
		for _, i := range m.Instances {
			mr.Instances = append(mr.Instances, v1alpha1.InstanceReport{Name: i.Name, Status: i.Status, IsWriter: i.IsWriter})
		}
		out.Metadata = mr
	}
	if !r.LastObserved.IsZero() {
		t := metaTime(r.LastObserved)
		out.LastObserved = &t
	}
	return out
}

// conditionsToStatus 는 lastTransitionTime 을 직전 값에서 잇고 message 를 상한 안으로 자른다.
// 잘린 condition 의 Type 을 돌려준다(호출하는 쪽이 로그로 남긴다).
func conditionsToStatus(cs []control.Condition, prev []metav1.Condition, generation int64, now time.Time) ([]metav1.Condition, []string) {
	if len(cs) == 0 {
		return nil, nil
	}
	nowT := metaTime(now)
	out := make([]metav1.Condition, 0, len(cs))
	var trimmed []string
	for _, c := range cs {
		status := metav1.ConditionFalse
		if c.Status {
			status = metav1.ConditionTrue
		}
		msg := c.Message
		if len(msg) > maxConditionMessage {
			msg = truncateUTF8(msg, maxConditionMessage)
			trimmed = append(trimmed, c.Type)
		}
		at := nowT
		for i := range prev {
			if prev[i].Type == c.Type && prev[i].Status == status {
				at = prev[i].LastTransitionTime
				break
			}
		}
		out = append(out, metav1.Condition{
			Type:               c.Type,
			Status:             status,
			ObservedGeneration: generation,
			LastTransitionTime: at,
			Reason:             c.Reason,
			Message:            msg,
		})
	}
	return out, trimmed
}

// truncateUTF8 는 n 바이트 안에서 rune 경계로 자른다. CRD 의 maxLength 는 문자 수지만 바이트로 자르면 언제나 그 안에 든다.
func truncateUTF8(s string, n int) string {
	for n > 0 && !utf8.RuneStart(s[n]) {
		n--
	}
	return s[:n]
}

func receiptsToStatus(m map[control.PgBouncerGroup]control.Receipt) map[string]v1alpha1.Receipt {
	if m == nil {
		return nil
	}
	out := make(map[string]v1alpha1.Receipt, len(m))
	for g, r := range m {
		out[g.String()] = v1alpha1.Receipt{
			ContractVersion:     r.ContractVersion,
			Generation:          r.Generation,
			Hosts:               cloneStrings(r.Hosts),
			Port:                r.Port,
			Mode:                string(r.Mode),
			ServerTLSMode:       r.ServerTLSMode,
			SkipReloadAfter:     r.SkipReloadAfter,
			ConvergedGeneration: r.ConvergedGeneration,
		}
	}
	return out
}

func startToStatus(s *control.StartGeneration) *v1alpha1.StartGeneration {
	if s == nil {
		return nil
	}
	return &v1alpha1.StartGeneration{
		Number:     s.Number,
		ObservedAt: metaTime(s.ObservedAt),
		Writer:     s.Writer,
		Readers:    cloneStrings(s.Readers),
		Endpoints:  cloneMap(s.Endpoints),
		MemberIPs:  cloneMap(s.MemberIPs),
		Port:       s.Port,
	}
}

// metaTime 은 초 단위로 잘라 UTC 로 둔다. 다음 tick 에 읽어 온 값과 Semantic 비교가 같아진다.
func metaTime(t time.Time) metav1.Time {
	if t.IsZero() {
		return metav1.Time{}
	}
	return metav1.NewTime(t.UTC().Truncate(time.Second))
}

// statusEqual 은 event 와 요약 로그를 남길지만 정한다. 커밋은 내용이 같아도 매번 한다(D-46).
func statusEqual(a, b v1alpha1.PgBouncerAuroraStatus) bool {
	return equality.Semantic.DeepEqual(a, b)
}

func cloneStrings(s []string) []string {
	if s == nil {
		return nil
	}
	return append([]string(nil), s...)
}

func cloneMap(m map[string]string) map[string]string {
	if m == nil {
		return nil
	}
	out := make(map[string]string, len(m))
	for k, v := range m {
		out[k] = v
	}
	return out
}

func cloneStringSlices(m map[string][]string) map[string][]string {
	if m == nil {
		return nil
	}
	out := make(map[string][]string, len(m))
	for k, v := range m {
		out[k] = cloneStrings(v)
	}
	return out
}

var errNoCredentials = errors.New("manager secret requires non-empty discovery_username and discovery_password")

// reportHeartbeat 는 표시 내용이 그대로일 때 lastObserved 만 새로 쓰는 간격이다.
const reportHeartbeat = time.Minute

// keepLastObserved 는 표시 내용이 직전과 같으면 lastObserved 를 직전 값으로 둔다. tick 시각을 매번 쓰면 status 가
// 매 tick 달라져(평시 초당 1회, 전환 중 초당 10회) CR 마다 실제 etcd 쓰기와 watch 사건이 생긴다. 내용이 같은
// 커밋은 API server 가 etcd 쓰기를 건너뛰므로(5.13 "왜 같은 내용도 커밋하나요") 이 값만 고정하면 그 전제가 선다.
// 살아 있음을 보이도록 reportHeartbeat 마다 한 번은 새 시각을 쓴다.
func keepLastObserved(cur, prev *v1alpha1.ReportStatus, now time.Time) {
	if cur == nil || prev == nil || prev.LastObserved == nil || now.Sub(prev.LastObserved.Time) >= reportHeartbeat {
		return
	}
	a, b := *cur, *prev
	a.LastObserved, b.LastObserved = nil, nil
	if equality.Semantic.DeepEqual(a, b) {
		cur.LastObserved = prev.LastObserved.DeepCopy()
	}
}
