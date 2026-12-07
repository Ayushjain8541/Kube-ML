GO ?= go
PKG ?= ./api/v1alpha1
RUN ?= .
BIN := $(CURDIR)/bin
CONTROLLER_GEN := $(BIN)/controller-gen-v0.19.0
SETUP_ENVTEST := $(BIN)/setup-envtest-fc84a60eaaae
ENVTEST_K8S_VERSION := 1.34.0
CRD_DIR := config/crd/bases
CHART_CRD_DIR := charts/kubeml/crds

.PHONY: generate check-generated test-envtest e2e

generate: $(CONTROLLER_GEN)
	$(CONTROLLER_GEN) object paths=./api/v1alpha1
	$(CONTROLLER_GEN) crd paths=./api/v1alpha1 output:crd:dir=$(CRD_DIR)
	cp $(CRD_DIR)/*.yaml $(CHART_CRD_DIR)/

check-generated: $(CONTROLLER_GEN)
	@set -eu; tmp=$$(mktemp -d); trap 'rm -rf "$$tmp"' EXIT; \
	mkdir -p "$$tmp/api" "$$tmp/crds"; \
	$(CONTROLLER_GEN) object paths=./api/v1alpha1 output:object:dir="$$tmp/api"; \
	$(CONTROLLER_GEN) crd paths=./api/v1alpha1 output:crd:dir="$$tmp/crds"; \
	diff -u api/v1alpha1/zz_generated.deepcopy.go "$$tmp/api/zz_generated.deepcopy.go"; \
	diff -ru $(CRD_DIR) "$$tmp/crds"; \
	diff -ru $(CHART_CRD_DIR) "$$tmp/crds"

test-envtest: $(SETUP_ENVTEST)
	@set -eu; KUBEBUILDER_ASSETS="$$($(SETUP_ENVTEST) --bin-dir "$(BIN)" use -p path $(ENVTEST_K8S_VERSION))"; \
	KUBEBUILDER_ASSETS="$$KUBEBUILDER_ASSETS" $(GO) test -count=1 -v $(PKG) -run '$(RUN)'

export TEST NEGATIVE_CONTROL
e2e:
	GO="$(GO)" ./hack/e2e.sh

$(CONTROLLER_GEN):
	@mkdir -p $(BIN)
	GOBIN=$(BIN) $(GO) install sigs.k8s.io/controller-tools/cmd/controller-gen@v0.19.0
	mv $(BIN)/controller-gen $@

$(SETUP_ENVTEST):
	@mkdir -p $(BIN)
	GOBIN=$(BIN) $(GO) install sigs.k8s.io/controller-runtime/tools/setup-envtest@v0.0.0-20250828001511-fc84a60eaaae
	mv $(BIN)/setup-envtest $@
