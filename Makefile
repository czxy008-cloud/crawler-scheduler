.PHONY: all build clean run tidy test deps

APP_NAME := crawler-scheduler
VERSION := 1.0.0
BUILD_TIME := $(shell date +%Y-%m-%d_%H:%M:%S)
GIT_COMMIT := $(shell git rev-parse --short HEAD 2>/dev/null || echo "unknown")

LDFLAGS := -ldflags "-X main.Version=${VERSION} -X main.BuildTime=${BUILD_TIME} -X main.GitCommit=${GIT_COMMIT}"

all: build

deps:
	go mod download

tidy:
	go mod tidy

build: deps
	go build ${LDFLAGS} -o ${APP_NAME} main.go

build-linux: deps
	CGO_ENABLED=0 GOOS=linux GOARCH=amd64 go build ${LDFLAGS} -o ${APP_NAME}-linux-amd64 main.go

build-windows: deps
	CGO_ENABLED=0 GOOS=windows GOARCH=amd64 go build ${LDFLAGS} -o ${APP_NAME}-windows-amd64.exe main.go

build-darwin: deps
	CGO_ENABLED=0 GOOS=darwin GOARCH=amd64 go build ${LDFLAGS} -o ${APP_NAME}-darwin-amd64 main.go

run: build
	./${APP_NAME}

test:
	go test -v ./...

clean:
	rm -f ${APP_NAME} ${APP_NAME}-* *.log
	rm -rf logs/
