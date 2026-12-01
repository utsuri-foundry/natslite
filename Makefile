export GOTOOLCHAIN := local

.PHONY: check verify fmt-check vet test build architecture race modules security

check: fmt-check vet test build

verify: check architecture race modules

# Include tracked and new Go files; never rewrite source during verification.
fmt-check:
	@files=$$(git ls-files --cached --others --exclude-standard -z -- '*.go' | xargs -0 -r gofmt -l) || exit 1; \
	if [ -n "$$files" ]; then printf 'Run gofmt on:\n%s\n' "$$files"; exit 1; fi

vet:
	go vet ./...

test:
	go test -timeout 300s ./...

build:
	go build -buildvcs=false ./...

architecture:
	go tool archcheck

race:
	@test "$$(go env GOOS)/$$(go env GOARCH)" = linux/amd64 || { echo 'Race gate requires the supported linux/amd64 target'; exit 1; }
	go test -race -timeout 600s ./...

modules:
	go mod verify
	go mod tidy -diff

# Explicit network lane using the scanner pinned by flake.lock.
security:
	govulncheck ./...
