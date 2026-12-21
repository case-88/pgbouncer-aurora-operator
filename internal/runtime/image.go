package runtime

import (
	"github.com/distribution/reference"

	"github.com/case-88/pgbouncer-aurora-operator/internal/control"
)

// normalizeImage 는 image 참조를 Docker 의 짧은 표기로 맞춘다. tag 도 digest 도 없으면 kubelet 처럼 :latest 를 붙인다.
// tag 와 digest 가 함께 있으면 Docker 규약(ParseDockerRef)대로 tag 를 버린다 — 받는 image 는 digest 가 정한다.
// containerd 는 status.containerStatuses[].image 를 정규화된 이름(docker.io/user/agent:1.0)으로 보고하므로,
// spec 원문(user/agent:1.0)과 문자열로 견주면 같은 image 가 영원히 다르게 보인다. 해석하지 못하는 값은 원문 그대로 둔다 —
// 두 원문이 같으면 여전히 같고, 다르면 여전히 다르다.
func normalizeImage(s string) string {
	if s == "" {
		return s
	}
	named, err := reference.ParseDockerRef(s)
	if err != nil {
		return s
	}
	return reference.FamiliarString(named)
}

// normalizeImages 는 control 이 image 를 문자열로 견주는 모든 입력을 같은 규칙으로 맞춘다(§5.13 4단계).
// 한 곳에 두는 이유: 하나라도 빠지면 그 쌍의 비교만 원문으로 남아 같은 image 가 다르게 보인다.
// SpecAgentConfigHash 는 Deployment 의 원문 image 로 이미 계산했으므로 여기서 바꾸지 않는다.
func normalizeImages(s *control.Snapshot) {
	s.Options.AgentImage = normalizeImage(s.Options.AgentImage)
	s.Manager.Image = normalizeImage(s.Manager.Image)
	if r := s.Collect.AgentRollout; r != nil {
		r.Image = normalizeImage(r.Image)
		r.SpecImageAtApproval = normalizeImage(r.SpecImageAtApproval)
	}
	if s.Kubernetes == nil {
		return
	}
	for _, gf := range s.Kubernetes.Groups {
		if d := gf.Deployment; d != nil {
			d.AgentImage = normalizeImage(d.AgentImage)
			d.AgentInitImage = normalizeImage(d.AgentInitImage)
		}
		for i := range gf.Pods {
			gf.Pods[i].AgentImage = normalizeImage(gf.Pods[i].AgentImage)
		}
	}
}
