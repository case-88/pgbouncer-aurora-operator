# controller-gen 은 go.mod 의 tool 지시자로 고정되어 있다. 별도 설치가 없다.

IMAGE ?= pgbouncer-aurora-operator:dev
PLATFORM ?= linux/arm64
PLATFORMS ?= linux/amd64,linux/arm64

.PHONY: build
build: ## 두 바이너리를 bin/ 에 만든다
	CGO_ENABLED=0 go build -trimpath -o bin/manager ./cmd/manager
	CGO_ENABLED=0 go build -trimpath -o bin/agent ./cmd/agent

.PHONY: image
image: ## 이미지 하나(/manager + /agent). IMAGE 와 PLATFORM 으로 바꾼다
	docker buildx build --platform $(PLATFORM) -t $(IMAGE) --load .

.PHONY: image-push
image-push: ## PLATFORMS 의 multi-arch 이미지를 만들어 IMAGE(registry 경로)로 push 한다. --load 는 multi-arch 를 받지 못한다
	docker buildx build --platform $(PLATFORMS) -t $(IMAGE) --push .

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
deploy-manifests: ## CRD 와 Manager 를 설치한다(server-side apply, CRD 크기 때문). IMAGE 를 manifest 에 넣는다. Agent patch 정책은 선택이라 넣지 않는다
	kubectl apply --server-side -f deploy/crd.yaml
	sed 's#image: IMAGE#image: $(IMAGE)#' deploy/manager.yaml | kubectl apply -f -

.PHONY: emulator-up
emulator-up: ## AWS Emulator 컨테이너를 127.0.0.1:9297 에 띄운다
	docker build -q -t aws-emulator hack/aws-emulator
	mkdir -p $$HOME/.aws/emulator
	docker run -d --rm --name awsemu --memory=2g -p 127.0.0.1:9297:9297 -v "$$HOME/.aws/emulator:/home/emulator/.aws/emulator" aws-emulator -b 0.0.0.0 -p 9297 -t off

.PHONY: test-emulator
test-emulator: ## emulator-up 으로 띄운 AWS Emulator 를 상대로 RDS 어댑터·회차를 돌린다
	AWS_PROFILE= AWS_ENDPOINT_URL=https://127.0.0.1:9297 AWS_CA_BUNDLE=$$HOME/.aws/emulator/9297/ca.pem AWS_REGION=us-east-1 \
	AWS_ACCESS_KEY_ID=$$(awk -F" = " "/aws_access_key_id/{print \$$2}" $$HOME/.aws/emulator/9297/emulator_credentials) \
	AWS_SECRET_ACCESS_KEY=$$(awk -F" = " "/aws_secret_access_key/{print \$$2}" $$HOME/.aws/emulator/9297/emulator_credentials) \
	go test -tags emulator -count=1 -run Emulator ./internal/observe/rds/
