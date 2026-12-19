FROM golang:1.27.5-alpine@sha256:8a75a689dd0c842764e6df05ff6d8a06fd2c2824f3668352f747bef28e6b39fa AS build
ENV CGO_ENABLED=0 GOWORK=off
# git checks the go-zenon checkout and stamps the binaries with this
# repository's commit.
RUN apk add --no-cache git && git config --global --add safe.directory '*'
WORKDIR /src/zeno/zeno-executor
COPY --from=go-zenon . /src/zenon-network/go-zenon
COPY go.mod go.sum ./
RUN want="$(sed -n 's/^toolchain //p' go.mod)"; got="$(go env GOVERSION)"; \
    [ "$got" = "$want" ] || { echo "image has $got, go.mod toolchain is $want" >&2; exit 1; }
RUN go mod download
# go-zenon-git is the checkout's .git directory, so the check compares
# the copied tree with the commit go.mod pins.
COPY scripts/check-go-zenon.sh scripts/
RUN --mount=type=bind,from=go-zenon-git,target=/src/zenon-network/go-zenon/.git,rw \
    scripts/check-go-zenon.sh /src/zenon-network/go-zenon
COPY . .
RUN [ -d .git ] || { echo "the zeno-executor checkout must be a plain clone: .git is a file (a git worktree)" >&2; exit 1; }
# The Go build tags for the binaries, empty by default. A devnet image
# passes devnet.
ARG GO_BUILD_TAGS=
RUN go build -buildvcs=true -tags "$GO_BUILD_TAGS" -o /out/ ./cmd/...

# The root test suite builds with cgo: go-zenon's secp256k1 helpers,
# which some tests import, exist only with cgo. The shipped binaries
# stay static builds from the build stage.
FROM build AS test
RUN apk add --no-cache gcc musl-dev
ENV CGO_ENABLED=1

FROM alpine:3.22@sha256:5291449c3df73caf6ed85e649dec1b9e818b39a5d8c871e97afc13e9cd5e8fa8 AS runtime
RUN addgroup -S -g 9999 gateway \
 && adduser -S -D -H -h /var/lib/gateway -s /sbin/nologin -G gateway -u 9999 gateway \
 && mkdir -p /var/lib/gateway \
 && chown 9999:9999 /var/lib/gateway \
 && chmod 0700 /var/lib/gateway
COPY --from=build /out/ /usr/local/bin/
USER 9999:9999
ENTRYPOINT ["executor"]
