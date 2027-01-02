BIN=bin
GO=go
all: serverledge executor serverledge-cli lb microvm-init

serverledge:
	$(GO) build -o $(BIN)/$@ cmd/$@/main.go

lb:
	CGO_ENABLED=0 $(GO) build -o $(BIN)/$@ cmd/$@/main.go

serverledge-cli:
	CGO_ENABLED=0 $(GO) build -o $(BIN)/$@ cmd/cli/main.go

executor:
	CGO_ENABLED=0 $(GO) build -o $(BIN)/$@ cmd/$@/executor.go

# init process of the Firecracker microVMs (must be static)
microvm-init:
	CGO_ENABLED=0 GOOS=linux $(GO) build -ldflags="-s -w" -o $(BIN)/$@ ./cmd/$@

# Builds the runtime images only for this machine, with the tag latest (see
# docs/runtimes.md). Choose some of them with, e.g.:
#   make local-images IMAGES="python314 go125"
DOCKERHUB_USER=grussorusso
IMAGES=python314 python314sklearn python314torch nodejs17ng go125 base
local-images:
	set -e; for i in $(IMAGES); do \
		docker build -t $(DOCKERHUB_USER)/serverledge-$$i -f images/$$i/Dockerfile .; \
	done
	@echo 'Built with the tag "latest": to use these images, set factory.images.tag: latest'
# Without this, make would find the directory with this name, and do nothing
images:
	@echo "Use local-images or release-images"; exit 1

# Builds the images for many architectures, and pushes them with a new tag:
#   make release-images TAG=2027-06
# Nodes use them when DefaultImagesTag changes (internal/container/runtimes.go).
PLATFORMS=linux/amd64,linux/arm64
BUILDER=serverledge
check-tag:
	@test -n "$(TAG)" -a "$(TAG)" != latest || { echo "Set TAG to a version, e.g.: TAG=2027-06"; exit 1; }
release-images: check-tag
	docker buildx inspect $(BUILDER) > /dev/null 2>&1 || docker buildx create --name $(BUILDER) --driver docker-container
	set -e; for i in $(IMAGES); do \
		docker buildx build --builder $(BUILDER) --platform $(PLATFORMS) --provenance=false \
			-t $(DOCKERHUB_USER)/serverledge-$$i:$(TAG) -f images/$$i/Dockerfile --push .; \
	done

# Runs integration tests (all tests EXCEPT unit tests)
test:
	$(GO) test -v $(shell $(GO) list ./... | grep -Ev 'internal/container|examples')

# Runs only unit tests
unit-test:
	go test -v -short ./internal/container/... ./internal/lb/...

.PHONY: serverledge serverledge-cli lb executor microvm-init test unit-test integration-test images local-images check-tag release-images

clean:
	@test -n "$(BIN)" && [ -d "$(BIN)" ] && rm -rf $(BIN) || { echo "Invalid BIN directory: $(BIN)"; exit 1; } && go clean -testcache

