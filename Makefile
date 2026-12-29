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

DOCKERHUB_USER=grussorusso
images:  image-python image-nodejs17ng image-base image-go
image-python:
	docker build -t $(DOCKERHUB_USER)/serverledge-python314 -f images/python314/Dockerfile .
	docker build -t $(DOCKERHUB_USER)/serverledge-python312ml -f images/python312ml/Dockerfile .
	docker build -t $(DOCKERHUB_USER)/serverledge-python314sklearn -f images/python314sklearn/Dockerfile .
	docker build -t $(DOCKERHUB_USER)/serverledge-python314torch -f images/python314torch/Dockerfile .
image-base:
	docker build -t $(DOCKERHUB_USER)/serverledge-base -f images/base-alpine/Dockerfile .
image-nodejs17ng:
	docker build -t $(DOCKERHUB_USER)/serverledge-nodejs17ng -f images/nodejs17ng/Dockerfile .
image-go:
	docker build -t $(DOCKERHUB_USER)/serverledge-go125 -f images/go125/Dockerfile .

push-images:
	docker push $(DOCKERHUB_USER)/serverledge-python314
	docker push $(DOCKERHUB_USER)/serverledge-base
	docker push $(DOCKERHUB_USER)/serverledge-nodejs17ng
	docker push $(DOCKERHUB_USER)/serverledge-python312ml
	docker push $(DOCKERHUB_USER)/serverledge-python314sklearn
	docker push $(DOCKERHUB_USER)/serverledge-python314torch
	docker push $(DOCKERHUB_USER)/serverledge-go125

# Runs integration tests (all tests EXCEPT unit tests)
test:
	$(GO) test -v $(shell $(GO) list ./... | grep -Ev 'internal/container|examples')

# Runs only unit tests
unit-test:
	go test -v -short ./internal/container/... ./internal/lb/...

.PHONY: serverledge serverledge-cli lb executor microvm-init test unit-test integration-test images

clean:
	@test -n "$(BIN)" && [ -d "$(BIN)" ] && rm -rf $(BIN) || { echo "Invalid BIN directory: $(BIN)"; exit 1; } && go clean -testcache

