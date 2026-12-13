# controller-gen 은 go.mod 의 tool 지시자로 고정되어 있다. 별도 설치가 없다.

IMAGE ?= pgbouncer-aurora-operator:dev
PLATFORM ?= linux/arm64

.PHONY: build
build: ## 두 바이너리를 bin/ 에 만든다
	CGO_ENABLED=0 go build -trimpath -o bin/manager ./cmd/manager
	CGO_ENABLED=0 go build -trimpath -o bin/agent ./cmd/agent

.PHONY: image
image: ## 이미지 하나(/manager + /agent). IMAGE 와 PLATFORM 으로 바꾼다
	docker buildx build --platform $(PLATFORM) -t $(IMAGE) --load .

.PHONY: generate
generate: ## deepcopy 와 CRD 매니페스트를 다시 만든다
	go tool controller-gen object:headerFile=/dev/null paths=./api/...
	go tool controller-gen crd paths=./api/... output:crd:dir=deploy
	go run ./hack/trimcrd deploy/pgbouncer-aurora.io_pgbouncerauroras.yaml && mv deploy/pgbouncer-aurora.io_pgbouncerauroras.yaml deploy/crd.yaml

ENVTEST_K8S_VERSION ?= 1.34.1

.PHONY: test
test:
	go vet ./...
	KUBEBUILDER_ASSETS="$$(go tool setup-envtest use -p path $(ENVTEST_K8S_VERSION))" \
	  go test -race ./...

.PHONY: diagrams
diagrams: ## workspace.dsl 과 .blueprint 문서의 그림 블록이 일치하는지 확인한다
	hack/diagrams.sh check

.PHONY: check
check: generate test diagrams ## 생성물이 최신인지까지 확인한다
	@git diff --quiet -- api deploy/crd.yaml || \
		{ echo "생성물이 소스와 어긋납니다. make generate 후 커밋하세요."; git diff --stat -- api deploy/crd.yaml; exit 1; }

.PHONY: deploy-manifests
deploy-manifests: ## CRD 와 Manager 를 설치한다(server-side apply, CRD 크기 때문). IMAGE 를 manifest 에 넣는다
	kubectl apply --server-side -f deploy/crd.yaml
	sed 's#image: IMAGE#image: $(IMAGE)#' deploy/manager.yaml | kubectl apply -f -

# AWS Emulator 를 상대로 RDS 어댑터·회차를 돌린다. emulator 를 띄우고 AWS_ENDPOINT_URL 등을 맞춘 뒤 실행한다.
.PHONY: test-emulator
test-emulator:
	go test -tags emulator -count=1 -run Emulator ./internal/observe/rds/
