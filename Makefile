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

# Runtime images (see docs/runtimes.md). Choose some of them with, e.g.:
#   make images IMAGES="python314 go125"
DOCKERHUB_USER=grussorusso
IMAGES=python314 python314sklearn python314torch nodejs17ng go125 base
images:
	set -e; for i in $(IMAGES); do \
		docker build -t $(DOCKERHUB_USER)/serverledge-$$i -f images/$$i/Dockerfile .; \
	done

# Publishing for many architectures, in two steps, to test the images in between:
#   make release-images TAG=2027-01    builds the images and pushes them with this tag only
#   make promote-images TAG=2027-01    makes them the latest ones, which nodes use
PLATFORMS=linux/amd64,linux/arm64
BUILDER=serverledge
check-tag:
	@test -n "$(TAG)" -a "$(TAG)" != latest || { echo "Set TAG to a version, e.g.: TAG=2027-01"; exit 1; }
release-images: check-tag
	docker buildx inspect $(BUILDER) > /dev/null 2>&1 || docker buildx create --name $(BUILDER) --driver docker-container
	set -e; for i in $(IMAGES); do \
		docker buildx build --builder $(BUILDER) --platform $(PLATFORMS) --provenance=false \
			-t $(DOCKERHUB_USER)/serverledge-$$i:$(TAG) -f images/$$i/Dockerfile --push .; \
	done
promote-images: check-tag
	set -e; for i in $(IMAGES); do \
		docker buildx imagetools create -t $(DOCKERHUB_USER)/serverledge-$$i:latest $(DOCKERHUB_USER)/serverledge-$$i:$(TAG); \
	done

# Runs integration tests (all tests EXCEPT unit tests)
test:
	$(GO) test -v $(shell $(GO) list ./... | grep -Ev 'internal/container|examples')

# Runs only unit tests
unit-test:
	go test -v -short ./internal/container/... ./internal/lb/...

.PHONY: serverledge serverledge-cli lb executor microvm-init test unit-test integration-test images check-tag release-images promote-images

clean:
	@test -n "$(BIN)" && [ -d "$(BIN)" ] && rm -rf $(BIN) || { echo "Invalid BIN directory: $(BIN)"; exit 1; } && go clean -testcache

