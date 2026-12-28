.PHONY: build-ui build-go test pack clean

GO_IMAGE ?= golang:1.27-alpine
PNPM ?= $(HOME)/.local/share/vite-plus/bin/pnpm
NODE_BIN ?= $(HOME)/.local/share/vite-plus/bin

build-ui:
	cd ui && PATH="$(NODE_BIN):$$PATH" $(PNPM) install --frozen-lockfile && PATH="$(NODE_BIN):$$PATH" $(PNPM) run build

test:
	docker run --rm -v "$(CURDIR):/src" -v strmsync-gomod:/go/pkg/mod -w /src $(GO_IMAGE) \
		sh -c "CGO_ENABLED=0 go vet ./... && CGO_ENABLED=0 go test -count=1 ./..."

build-linux-amd64:
	docker run --rm -v "$(CURDIR):/src" -v strmsync-gomod:/go/pkg/mod -w /src $(GO_IMAGE) \
		sh -c "CGO_ENABLED=0 GOOS=linux GOARCH=amd64 go build -trimpath -ldflags='-s -w' -o strmsync ./cmd/strmsync"

clean:
	rm -rf strmsync dist ui/dist ui/dist-iframe ui/index.html ui/assets
