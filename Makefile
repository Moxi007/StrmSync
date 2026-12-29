.PHONY: build-ui build-go test bench build-linux-amd64 build-matrix pack clean

GO_IMAGE ?= golang:1.27-alpine
PNPM ?= $(HOME)/.local/share/vite-plus/bin/pnpm
NODE_BIN ?= $(HOME)/.local/share/vite-plus/bin

build-ui:
	cd ui && PATH="$(NODE_BIN):$$PATH" $(PNPM) install --frozen-lockfile && PATH="$(NODE_BIN):$$PATH" $(PNPM) run build

test:
	docker run --rm -v "$(CURDIR):/src" -v strmsync-gomod:/go/pkg/mod -w /src $(GO_IMAGE) \
		sh -c "CGO_ENABLED=0 go vet ./... && CGO_ENABLED=0 go test -count=1 ./..."

bench:
	docker run --rm -v "$(CURDIR):/src" -v strmsync-gomod:/go/pkg/mod -w /src $(GO_IMAGE) \
		sh -c "CGO_ENABLED=0 go test -run=^$$ -bench=. -benchmem -benchtime=3x ./internal/store ./internal/source/localfs ./internal/core ./internal/source/gdrive ./internal/source/rclone ./internal/source/openlist ./internal/source/clouddrive2"

build-linux-amd64:
	docker run --rm -v "$(CURDIR):/src" -v strmsync-gomod:/go/pkg/mod -w /src $(GO_IMAGE) \
		sh -c "CGO_ENABLED=0 GOOS=linux GOARCH=amd64 go build -trimpath -ldflags='-s -w' -o strmsync ./cmd/strmsync"

build-matrix:
	docker run --rm -v "$(CURDIR):/src" -v strmsync-gomod:/go/pkg/mod -w /src $(GO_IMAGE) \
		sh -c 'set -e; for spec in "linux amd64" "linux arm64" "darwin arm64"; do set -- $$spec; out="/tmp/strmsync-$$1-$$2"; CGO_ENABLED=0 GOOS=$$1 GOARCH=$$2 go build -trimpath -ldflags="-s -w" -o "$$out" ./cmd/strmsync; rm -f "$$out"; done'

clean:
	rm -rf strmsync dist ui/dist ui/dist-iframe ui/index.html ui/assets
