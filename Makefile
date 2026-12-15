IMAGE ?= csi-driver-syncthing:latest
PLATFORMS ?= linux/amd64,linux/arm64
HELM_RELEASE ?= csi-driver-syncthing
HELM_NAMESPACE ?= csi-syncthing
HELM_CHART ?= ./config
HELM_ARGS ?=
RELEASE_TAG ?=
KIND_CLUSTER_NAME ?= csi-sanity
KUBERNETES_STORAGE_E2E_CLUSTER_NAME ?= csi-storage-e2e
KUBERNETES_VERSION ?= v1.34.0
KIND_NODE_IMAGE ?= kindest/node:$(KUBERNETES_VERSION)
CSI_STORAGE_E2E_ARTIFACTS ?= artifacts/kubernetes-storage-e2e
CSI_STORAGE_E2E_FULL_ARTIFACTS ?= artifacts/kubernetes-storage-e2e-full

.PHONY: deps generate fmt lint test test-race docker-build docker-push release helm-upgrade-install csi-sanity csi-sanity-clean external-peer-e2e external-peer-e2e-clean syncthing-upgrade-e2e syncthing-upgrade-e2e-clean kubernetes-storage-e2e kubernetes-storage-e2e-focused kubernetes-storage-e2e-full kubernetes-storage-e2e-clean

generate:
	go run sigs.k8s.io/controller-tools/cmd/controller-gen@v0.19.0 object paths="./api/..."

deps:
	go mod tidy

fmt:
	gofmt -w api/v1alpha1/*.go cmd/*/*.go internal/*/*.go

lint:
	helm lint config
	helm lint config --set csiSanity.enabled=true
	bash -n integration-tests/external-peer/run.sh
	bash -n integration-tests/csi-sanity/run.sh
	bash -n integration-tests/syncthing-upgrade/run.sh

test:
	go test ./...

test-race:
	go test -race ./...

docker-build:
	docker buildx build --platform $(PLATFORMS) --load --target manager -t $(IMAGE) .

docker-push:
	docker buildx build --platform $(PLATFORMS) --push --target manager -t $(IMAGE) .

helm-upgrade-install:
	helm upgrade --install $(HELM_RELEASE) $(HELM_CHART) --namespace $(HELM_NAMESPACE) --create-namespace $(HELM_ARGS)

# Only release merged main commits; the tag triggers the image/release workflow.
release:
	@printf '%s' '$(RELEASE_TAG)' | grep -Eq '^v[0-9]+\.[0-9]+\.[0-9]+$$' || { echo 'RELEASE_TAG must be v<major>.<minor>.<patch>' >&2; exit 1; }
	git fetch origin main
	git tag "$(RELEASE_TAG)" origin/main
	git push origin "refs/tags/$(RELEASE_TAG)"

csi-sanity:
	KIND_CLUSTER_NAME=$(KIND_CLUSTER_NAME) bash ./integration-tests/csi-sanity/run.sh

csi-sanity-clean:
	kind delete cluster --name $(KIND_CLUSTER_NAME)

EXTERNAL_PEER_E2E_CLUSTER_NAME ?= syncthing-peer-e2e

external-peer-e2e:
	KIND_CLUSTER_NAME=$(EXTERNAL_PEER_E2E_CLUSTER_NAME) bash ./integration-tests/external-peer/run.sh

external-peer-e2e-clean:
	kind delete cluster --name $(EXTERNAL_PEER_E2E_CLUSTER_NAME)

SYNCTHING_UPGRADE_CLUSTER_NAME ?= syncthing-upgrade

syncthing-upgrade-e2e:
	KIND_CLUSTER_NAME=$(SYNCTHING_UPGRADE_CLUSTER_NAME) bash ./integration-tests/syncthing-upgrade/run.sh

syncthing-upgrade-e2e-clean:
	kind delete cluster --name $(SYNCTHING_UPGRADE_CLUSTER_NAME)

kubernetes-storage-e2e:
	KIND_CLUSTER_NAME=$(KUBERNETES_STORAGE_E2E_CLUSTER_NAME) KUBERNETES_VERSION=$(KUBERNETES_VERSION) KIND_NODE_IMAGE=$(KIND_NODE_IMAGE) CSI_STORAGE_E2E_ARTIFACTS=$(CSI_STORAGE_E2E_FULL_ARTIFACTS) KUBERNETES_STORAGE_E2E_SUITE=full bash ./integration-tests/kubernetes-storage-e2e/run.sh

kubernetes-storage-e2e-focused:
	KIND_CLUSTER_NAME=$(KUBERNETES_STORAGE_E2E_CLUSTER_NAME) KUBERNETES_VERSION=$(KUBERNETES_VERSION) KIND_NODE_IMAGE=$(KIND_NODE_IMAGE) CSI_STORAGE_E2E_ARTIFACTS=$(CSI_STORAGE_E2E_ARTIFACTS) bash ./integration-tests/kubernetes-storage-e2e/run.sh

kubernetes-storage-e2e-full:
	KIND_CLUSTER_NAME=$(KUBERNETES_STORAGE_E2E_CLUSTER_NAME) KUBERNETES_VERSION=$(KUBERNETES_VERSION) KIND_NODE_IMAGE=$(KIND_NODE_IMAGE) CSI_STORAGE_E2E_ARTIFACTS=$(CSI_STORAGE_E2E_FULL_ARTIFACTS) KUBERNETES_STORAGE_E2E_SUITE=full bash ./integration-tests/kubernetes-storage-e2e/run.sh

kubernetes-storage-e2e-clean:
	kind delete cluster --name $(KUBERNETES_STORAGE_E2E_CLUSTER_NAME)
