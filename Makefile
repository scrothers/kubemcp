.PHONY: build test test-race lint cover test-integration kind-up kind-down

build:
	go build -o bin/kubemcp ./cmd/kubemcp

test:
	go test ./...

test-race:
	go test -race ./...

lint:
	go vet ./...
	golangci-lint run ./...

cover:
	go test -cover ./internal/...

KIND_CLUSTER    ?= kubemcp-it
KIND_KUBECONFIG ?= $(CURDIR)/bin/kind-kubeconfig
# The exec and cp tests need a shell and tar; loading the image keeps
# test runs off the network after the first pull.
TEST_IMAGE      ?= busybox:1.37.0

# Creates or reuses the local kind cluster, with its own kubeconfig so
# ~/.kube/config is left alone.
kind-up:
	@kind get clusters | grep -qx '$(KIND_CLUSTER)' || \
		kind create cluster --name '$(KIND_CLUSTER)' --kubeconfig '$(KIND_KUBECONFIG)' --wait 120s
	@kind get kubeconfig --name '$(KIND_CLUSTER)' > '$(KIND_KUBECONFIG)'
	@docker image inspect '$(TEST_IMAGE)' >/dev/null 2>&1 || docker pull -q '$(TEST_IMAGE)'
	@# A single-platform archive: kind load docker-image fails on multi-arch
	@# indexes from Docker's containerd image store.
	@docker save --platform "linux/$$(go env GOARCH)" -o '$(CURDIR)/bin/test-image.tar' '$(TEST_IMAGE)'
	@kind load image-archive '$(CURDIR)/bin/test-image.tar' --name '$(KIND_CLUSTER)' >/dev/null

kind-down:
	kind delete cluster --name '$(KIND_CLUSTER)'

test-integration: kind-up
	KUBEMCP_KUBECONFIG='$(KIND_KUBECONFIG)' go test -tags=integration -count=1 -timeout=5m ./test/integration/...
