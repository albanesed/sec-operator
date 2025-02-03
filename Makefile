IMG ?= sec-operator:latest
BINARY ?= bin/sec-operator

.PHONY: all test build docker-build generate install deploy samples clean vet

all: test build

## test: run all tests with race detector
test:
	go test -race ./...

## vet: run go vet
vet:
	go vet ./...

## build: compile the operator binary
build:
	@mkdir -p bin
	CGO_ENABLED=0 go build -ldflags="-s -w" -o $(BINARY) ./cmd/operator/

## docker-build: build the container image
docker-build:
	docker build -t $(IMG) .

## generate: regenerate CRD manifests and deepcopy (requires controller-gen)
generate:
	@echo "CRD and deepcopy are hand-written for this MVP."
	@echo "Run 'controller-gen crd paths=./api/... output:crd:dir=config/crd/bases' if needed."

## install: apply CRD to the current cluster
install:
	kubectl apply -f config/crd/bases/

## deploy: deploy the operator to the current cluster
deploy: install
	kubectl apply -f config/deploy/

## samples: apply sample CorrelationRules
samples:
	kubectl apply -f config/samples/

## clean: remove build artifacts
clean:
	rm -rf bin/
