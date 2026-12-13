package runtime

import (
	"testing"
	"time"

	"github.com/case-88/pgbouncer-aurora-operator/internal/contract"
	"github.com/case-88/pgbouncer-aurora-operator/internal/control"
)

func TestNormalizeImage(t *testing.T) {
	cases := []struct{ a, b string }{
		{"user/agent:1.0", "docker.io/user/agent:1.0"},
		{"agent:1.0", "docker.io/library/agent:1.0"},
		{"user/agent", "docker.io/user/agent:latest"},
		{"ghcr.io/x/agent:1.0", "ghcr.io/x/agent:1.0"},
		{"localhost:5000/agent", "localhost:5000/agent:latest"},
	}
	for _, c := range cases {
		if normalizeImage(c.a) != normalizeImage(c.b) {
			t.Errorf("%q and %q must compare equal: %q vs %q", c.a, c.b, normalizeImage(c.a), normalizeImage(c.b))
		}
	}
	for _, pair := range [][2]string{{"user/agent:1.0", "user/agent:1.1"}, {"user/agent:1.0", "ghcr.io/user/agent:1.0"}} {
		if normalizeImage(pair[0]) == normalizeImage(pair[1]) {
			t.Errorf("%q and %q must stay different", pair[0], pair[1])
		}
	}
	if got := normalizeImage("Not A Ref"); got != "Not A Ref" {
		t.Errorf("unparsable reference changed: %q", got)
	}
}

// control 이 image 를 문자열로 견주는 모든 입력이 같은 규칙을 지난다. 하나라도 빠지면 pin 을 짧은 이름으로 쓴 CR 에서
// Pod status 의 정규화된 이름과 영원히 달라 Agent 교체가 수렴하지 않는다.
func TestNormalizeImagesCoversEveryComparedString(t *testing.T) {
	g := control.PgBouncerGroup{Role: control.RoleWriter}
	s := control.Snapshot{
		Options: control.Options{AgentImage: "user/agent:1.0"},
		Manager: control.ManagerFacts{Image: "docker.io/user/agent:1.0"},
		Collect: control.Collect{AgentRollout: &control.AgentRollout{Image: "docker.io/user/agent:1.0", SpecImageAtApproval: "user/agent:1.0"}},
		Kubernetes: &control.KubernetesFacts{Groups: map[control.PgBouncerGroup]control.GroupFacts{g: {
			Deployment: &control.DeploymentFacts{AgentImage: "user/agent:1.0", AgentInitImage: "docker.io/user/agent:1.0"},
			Pods:       []control.PodFacts{{Name: "p", AgentImage: "docker.io/user/agent:1.0"}},
		}}},
	}
	normalizeImages(&s)
	gf := s.Kubernetes.Groups[g]
	got := []string{s.Options.AgentImage, s.Manager.Image, s.Collect.AgentRollout.Image, s.Collect.AgentRollout.SpecImageAtApproval,
		gf.Deployment.AgentImage, gf.Deployment.AgentInitImage, gf.Pods[0].AgentImage}
	for i, v := range got {
		if v != "user/agent:1.0" {
			t.Errorf("field %d = %q, want user/agent:1.0", i, v)
		}
	}
}

// 승인된 Agent 교체의 마지막 그룹이 수렴했는데 Pod status image 만 정규화된 이름(containerd)인 경우다.
// 정규화하지 않으면 control 이 그 Pod 를 옛 image 로 보아 교체가 영원히 끝나지 않는다.
func TestShortImagePinConvergesThroughDecide(t *testing.T) {
	snap := func() control.Snapshot {
		const pin = "user/agent:1.0"
		g := control.PgBouncerGroup{Role: control.RoleWriter}
		return control.Snapshot{
			Now:             time.Date(2026, 3, 1, 0, 0, 0, 0, time.UTC),
			ContractVersion: contract.Version,
			Options:         control.Options{AgentImage: pin, UpgradePolicy: control.UpgradeRollout},
			Collect: control.Collect{
				AgentApproval: &control.AgentApproval{ID: "cron:x", Source: SourceCron, Outcome: control.ApprovalApproved},
				AgentRollout: &control.AgentRollout{ApprovalID: "cron:x", Policy: control.UpgradeRollout,
					SpecImageAtApproval: pin, Image: pin, TargetContract: contract.Version},
			},
			Kubernetes: &control.KubernetesFacts{Groups: map[control.PgBouncerGroup]control.GroupFacts{g: {
				ConfigMap: &control.ConfigMapFacts{Current: &control.PublishedFacts{Generation: 1, Hosts: []string{"h"}, Port: 5432}},
				Deployment: &control.DeploymentFacts{AgentImage: pin, AgentInitImage: pin, AgentConfigHash: "hash",
					Replicas: 1, UpdatedReplicas: 1, ReadyReplicas: 1, AvailableReplicas: 1, Generation: 1, ObservedGeneration: 1},
				SpecAgentConfigHash: "hash",
				Pods: []control.PodFacts{{Name: "p", UID: "u", Ready: true, AgentImage: "docker.io/" + pin,
					AckState: control.AckOK, AckGeneration: 1}},
			}}},
		}
	}
	raw := control.Decide(snap())
	if raw.Status.Collect.AgentRollout == nil {
		t.Fatal("fixture must not converge without normalization; it no longer exercises the image comparison")
	}
	s := snap()
	normalizeImages(&s)
	if d := control.Decide(s); d.Status.Collect.AgentRollout != nil {
		t.Fatalf("rollout still pending after normalization: images=%v reasons=%q", d.AgentImage, d.Gate.Reasons)
	}
}
