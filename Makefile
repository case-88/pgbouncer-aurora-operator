# controller-gen 은 go.mod 의 tool 지시자로 고정되어 있다. 별도 설치가 없다.

IMAGE ?= pgbouncer-aurora-operator:dev
PLATFORM ?= linux/arm64
PLATFORMS ?= linux/amd64,linux/arm64
# crds 차트가 쓰는 deploy/crd.yaml 사본. generate 가 맞추고 check-generated 가 어긋남을 잡는다
CHART_CRD := charts/pgbouncer-aurora-crds/files/crd.yaml
# AWS Emulator RPM 의 아키텍처. Docker 가 도는 머신과 같아야 한다(Apple Silicon·arm64 Linux 는 aarch64, CI runner 는 x86_64)
EMULATOR_RPM_ARCH ?= $(shell uname -m | sed 's/^arm64$$/aarch64/')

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
generate: ## deepcopy 와 CRD 매니페스트를 다시 만들고 crds 차트 사본을 맞춘다
	go tool controller-gen object:headerFile=/dev/null paths=./api/...
	go tool controller-gen crd:generateEmbeddedObjectMeta=true paths=./api/... output:crd:dir=deploy
	go run ./hack/trimcrd deploy/pgbouncer-aurora.io_pgbouncerauroras.yaml && mv deploy/pgbouncer-aurora.io_pgbouncerauroras.yaml deploy/crd.yaml
	cp deploy/crd.yaml $(CHART_CRD)

.PHONY: helm-crds
helm-crds: ## deploy/crd.yaml 을 crds 차트로 복사만 한다(generate 도 마지막에 한다)
	cp deploy/crd.yaml $(CHART_CRD)

ENVTEST_K8S_VERSION ?= 1.34.1

.PHONY: test
test:
	go vet ./...
	KUBEBUILDER_ASSETS="$$(go tool setup-envtest use -p path $(ENVTEST_K8S_VERSION))" \
	  go test -race ./...

.PHONY: diagrams
diagrams: ## workspace.dsl 과 .blueprint 문서의 그림 블록이 일치하는지 확인한다
	hack/diagrams.sh check

.PHONY: check-generated
check-generated: generate ## 생성물(deepcopy·CRD·crds 차트 사본)이 커밋된 내용과 같은지 본다. CI 도 이것을 돈다
	@git diff --quiet -- api deploy/crd.yaml $(CHART_CRD) || \
		{ echo "생성물이 소스와 어긋납니다. make generate 후 커밋하세요."; git diff --stat -- api deploy/crd.yaml $(CHART_CRD); exit 1; }

.PHONY: check
check: check-generated test diagrams ## 생성물이 최신인지까지 확인한다

# helm-check 가 deploy/ 와 차트 렌더에서 같아야 한다고 보는 부분(yq v4 식). 이름·label·selector·image 처럼
# 설치 방식에 따라 달라지는 값은 뺀다. 종류마다 한 문서씩이라 kind 로 정렬해 맞춘다
HELM_CONTRACT = [.] | map(select(.kind != null)) | map( \
	(select(.kind == "CustomResourceDefinition") | del(.metadata.labels) | del(.metadata.annotations."helm.sh/resource-policy")), \
	(select(.kind == "ClusterRole" or .kind == "Role") | {"kind": .kind, "rules": .rules}), \
	(select(.kind == "Deployment") | {"kind": .kind, "spec": (.spec | del(.selector) | del(.template.metadata) \
		| del(.template.spec.serviceAccountName) | del(.template.spec.containers[].image) \
		| del(.template.spec.affinity.podAntiAffinity.preferredDuringSchedulingIgnoredDuringExecution[].podAffinityTerm.labelSelector))}), \
	(select(.kind == "PodDisruptionBudget") | {"kind": .kind, "spec": (.spec | del(.selector))}), \
	(select(.kind == "ValidatingAdmissionPolicy" or .kind == "ValidatingAdmissionPolicyBinding") | {"kind": .kind, "name": .metadata.name, "spec": .spec}), \
	(select(.kind == "PgBouncerAurora") | {"kind": .kind, "name": .metadata.name, "namespace": .metadata.namespace, "spec": .spec}) \
	) | sort_by(.kind) | sort_keys(..)

.PHONY: helm-check
helm-check: ## 세 차트를 lint 하고, 기본값 렌더가 deploy/ 의 manifest·예시 CR 과 같은지 본다. helm 과 yq v4 가 필요하다
	helm lint --strict charts/pgbouncer-aurora-crds charts/pgbouncer-aurora-operator
	for f in charts/pgbouncer-aurora/ci/*-values.yaml; do helm lint --strict charts/pgbouncer-aurora -f $$f || exit 1; done
	@set -e; t=$$(mktemp -d); trap 'rm -rf "$$t"' EXIT; \
	helm template pgbouncer-aurora-crds charts/pgbouncer-aurora-crds >"$$t/chart.yaml"; \
	helm template pgbouncer-aurora-operator charts/pgbouncer-aurora-operator -n pgbouncer-aurora-system \
		--set agentAdmissionPolicy.enabled=true >>"$$t/chart.yaml"; \
	helm template orders charts/pgbouncer-aurora -n db -f charts/pgbouncer-aurora/ci/example-values.yaml >>"$$t/chart.yaml"; \
	yq ea -o=json '$(HELM_CONTRACT)' deploy/crd.yaml deploy/manager.yaml deploy/agent-admission-policy.yaml \
		deploy/agent-rbac.yaml deploy/example-cr.yaml >"$$t/deploy.json"; \
	yq ea -o=json '$(HELM_CONTRACT)' "$$t/chart.yaml" >"$$t/chart.json"; \
	diff -u --label deploy/ "$$t/deploy.json" --label charts/ "$$t/chart.json" || \
		{ echo "차트 렌더가 deploy/ 와 어긋납니다(위 diff). 둘을 함께 고치세요."; exit 1; }; \
	helm template 123 charts/pgbouncer-aurora -n 456 -f charts/pgbouncer-aurora/ci/create-values.yaml \
		--set-string secrets.manager.name=789 --set-string secrets.user.name=true >"$$t/scalars.yaml"; \
	yq ea -e '[.] | map(select(.kind != null)) | map((.metadata.name, .metadata.namespace, .metadata.labels[], (select(.kind == "PgBouncerAurora") | .spec.secrets[])) | tag) | map(select(. != "!!str")) | length == 0' "$$t/scalars.yaml" >/dev/null || \
		{ echo "숫자·불리언으로 읽히는 이름이 문자열로 렌더되지 않습니다. charts/pgbouncer-aurora 템플릿의 quote 를 확인하세요."; exit 1; }

.PHONY: deploy-manifests
deploy-manifests: ## CRD 와 Manager 를 설치한다(server-side apply, CRD 크기 때문). IMAGE 를 manifest 에 넣는다. Agent patch 정책은 선택이라 넣지 않는다
	kubectl apply --server-side -f deploy/crd.yaml
	sed 's#image: IMAGE#image: $(IMAGE)#' deploy/manager.yaml | kubectl apply -f -

.PHONY: emulator-up
emulator-up: ## AWS Emulator 컨테이너를 127.0.0.1:9297 에 띄운다
	docker build -q -t aws-emulator --build-arg TARGETARCH_RPM=$(EMULATOR_RPM_ARCH) hack/aws-emulator
	mkdir -p $$HOME/.aws/emulator
	docker run -d --rm --name awsemu --memory=2g -p 127.0.0.1:9297:9297 -v "$$HOME/.aws/emulator:/home/emulator/.aws/emulator" aws-emulator -b 0.0.0.0 -p 9297 -t off

.PHONY: test-emulator
test-emulator: ## emulator-up 으로 띄운 AWS Emulator 를 상대로 RDS 어댑터·회차를 돌린다
	AWS_PROFILE= AWS_ENDPOINT_URL=https://127.0.0.1:9297 AWS_CA_BUNDLE=$$HOME/.aws/emulator/9297/ca.pem AWS_REGION=us-east-1 \
	AWS_ACCESS_KEY_ID=$$(awk -F" = " "/aws_access_key_id/{print \$$2}" $$HOME/.aws/emulator/9297/emulator_credentials) \
	AWS_SECRET_ACCESS_KEY=$$(awk -F" = " "/aws_secret_access_key/{print \$$2}" $$HOME/.aws/emulator/9297/emulator_credentials) \
	go test -tags emulator -count=1 -run Emulator ./internal/observe/rds/
