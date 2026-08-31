// trimcrd 는 생성된 CRD 에서 spec.pgbouncer 하위의 description 을 지운다.
//
// 그 하위는 Kubernetes Deployment/Pod 스키마를 그대로 펼친 것이고, 설명이
// CRD 전체의 **97%** 를 차지한다(475 KB / 492 KB). 같은 설명을 사용자는
// `kubectl explain deployment...` 로 이미 볼 수 있으므로 우리 CRD 가 그것을
// 중복으로 나를 이유가 없다.
//
// 우리 필드 설명은 전부 남는다 — 그것이 필드 의미의 정본이고
// (.docs/configuration.md) `kubectl explain` 이 그것을 보여 주는 유일한 경로다.
package main

import (
	"bytes"
	"fmt"
	"os"

	"gopkg.in/yaml.v3"
)

func main() {
	if len(os.Args) != 2 {
		fmt.Fprintln(os.Stderr, "usage: trimcrd <crd.yaml>")
		os.Exit(2)
	}
	path := os.Args[1]
	raw, err := os.ReadFile(path)
	if err != nil {
		fail(err)
	}

	var doc yaml.Node
	if err := yaml.Unmarshal(raw, &doc); err != nil {
		fail(err)
	}

	n := 0
	for _, props := range find(&doc, "properties") {
		for i := 0; i+1 < len(props.Content); i += 2 {
			if props.Content[i].Value == "pgbouncer" {
				n += stripDescriptions(props.Content[i+1])
			}
		}
	}
	if n == 0 {
		fail(fmt.Errorf("spec.pgbouncer 하위에서 description 을 찾지 못했다 — 구조가 바뀌었는지 확인하라"))
	}

	// controller-gen 이 들여쓰기 2 로 쓰므로 같게 맞춘다. 기본값 4 로 쓰면
	// 지운 것보다 늘어난 것이 많아 파일이 오히려 커진다.
	var buf bytes.Buffer
	enc := yaml.NewEncoder(&buf)
	enc.SetIndent(2)
	if err := enc.Encode(&doc); err != nil {
		fail(err)
	}
	if err := enc.Close(); err != nil {
		fail(err)
	}
	if err := os.WriteFile(path, buf.Bytes(), 0o644); err != nil {
		fail(err)
	}
	fmt.Printf("trimcrd: %s — description %d개 제거, %d → %d bytes (%d%%)\n",
		path, n, len(raw), buf.Len(), buf.Len()*100/len(raw))
}

// find 는 트리 전체에서 주어진 키의 값 노드를 모은다.
func find(n *yaml.Node, key string) []*yaml.Node {
	var out []*yaml.Node
	if n.Kind == yaml.MappingNode {
		for i := 0; i+1 < len(n.Content); i += 2 {
			if n.Content[i].Value == key {
				out = append(out, n.Content[i+1])
			}
		}
	}
	for _, c := range n.Content {
		out = append(out, find(c, key)...)
	}
	return out
}

// stripDescriptions 는 하위 트리 전체에서 description 키를 지운다.
func stripDescriptions(n *yaml.Node) int {
	removed := 0
	if n.Kind == yaml.MappingNode {
		kept := make([]*yaml.Node, 0, len(n.Content))
		for i := 0; i+1 < len(n.Content); i += 2 {
			if n.Content[i].Value == "description" {
				removed++
				continue
			}
			kept = append(kept, n.Content[i], n.Content[i+1])
		}
		n.Content = kept
	}
	for _, c := range n.Content {
		removed += stripDescriptions(c)
	}
	return removed
}

func fail(err error) {
	fmt.Fprintln(os.Stderr, "trimcrd:", err)
	os.Exit(1)
}
