# controller-gen 은 go.mod 의 tool 지시자로 고정되어 있다. 별도 설치가 없다.

.PHONY: generate
generate: ## deepcopy 와 CRD 매니페스트를 다시 만든다
	go tool controller-gen object:headerFile=/dev/null paths=./api/...
	go tool controller-gen crd paths=./api/... output:crd:dir=deploy
	go run ./hack/trimcrd deploy/pgbouncer-aurora.io_pgbouncerauroras.yaml && mv deploy/pgbouncer-aurora.io_pgbouncerauroras.yaml deploy/crd.yaml

.PHONY: test
test:
	go vet ./...
	go test ./...

.PHONY: check
check: generate test ## 생성물이 최신인지까지 확인한다
	@git diff --quiet -- api config || \
		{ echo "생성물이 소스와 어긋납니다. make generate 후 커밋하세요."; git diff --stat -- api config; exit 1; }
