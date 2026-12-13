package control

// targetImage 는 이번 tick 의 목표 Agent image 와, 정하지 못했으면 그 이유다(§5.11c 4.4).
// spec.agent.image pin 이 있으면 그 값이다. 없으면 최신 revision 의 Ready 리더 Manager 가 실제로 실행 중인 image 다.
// 옛 리더의 image 를 목표로 삼아 Agent 를 되감지 않도록 셋 중 하나라도 아니면 쓰지 않는다.
func targetImage(o Options, mgr ManagerFacts) (string, string) {
	if o.AgentImage != "" {
		return o.AgentImage, ""
	}
	if mgr.Image == "" {
		return "", "manager image unknown"
	}
	if !mgr.ReadyLatestLeader {
		return "", "manager pod is not the ready latest-revision leader"
	}
	return mgr.Image, ""
}

// firstCreateImages 는 Deployment 가 아직 없는 spec 그룹에만 목표 image 로 첫 생성을 허가한다(D-54).
// 있는 Deployment 의 image 는 건드리지 않는다 — 그 교체는 승인 경로(19단계)가 정한다.
// Kubernetes 사실을 모르면 없는 것인지 알 수 없으므로 아무것도 허가하지 않는다.
func firstCreateImages(s Snapshot, groups []PgBouncerGroup, d *Decision) string {
	if s.Kubernetes == nil {
		return ""
	}
	img, reason := "", ""
	for _, g := range groups {
		if s.Kubernetes.Groups[g].Deployment != nil {
			continue
		}
		if img == "" && reason == "" {
			img, reason = targetImage(s.Options, s.Manager)
		}
		if img == "" {
			return reason
		}
		if d.AgentImage == nil {
			d.AgentImage = map[PgBouncerGroup]string{}
		}
		d.AgentImage[g] = img
	}
	return ""
}
