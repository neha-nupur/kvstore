# syntax=docker/dockerfile:1

# ---- build stage ----------------------------------------------------------
# The module has zero external dependencies (see go.mod), so this build
# never touches the network beyond pulling the base image itself — no
# go.sum, no vendor directory, no proxy configuration to get right.
FROM golang:1.22-bookworm AS build
WORKDIR /src
COPY go.mod ./
COPY cmd/ ./cmd/
COPY internal/ ./internal/

# CGO_ENABLED=0 + a static build is what lets the runtime stage below be a
# scratch-adjacent distroless image with no libc at all.
RUN --mount=type=cache,target=/root/.cache/go-build \
    CGO_ENABLED=0 GOOS=linux go build -trimpath -ldflags="-s -w" -o /out/kvnode    ./cmd/kvnode && \
    CGO_ENABLED=0 GOOS=linux go build -trimpath -ldflags="-s -w" -o /out/kvgateway ./cmd/kvgateway && \
    CGO_ENABLED=0 GOOS=linux go build -trimpath -ldflags="-s -w" -o /out/kvctl     ./cmd/kvctl

# ---- runtime stage ----------------------------------------------------------
# distroless "static" includes CA certificates (needed for the AI subsystem's
# optional outbound HTTPS call to the Anthropic API) but no shell, package
# manager, or other attack surface — appropriate for a raft node that's
# reachable directly from the network.
FROM gcr.io/distroless/static-debian12:latest AS runtime
COPY --from=build /out/kvnode /out/kvgateway /out/kvctl /usr/local/bin/

# Every binary is on PATH; docker-compose.yml's per-service "command:"
# picks which one actually runs, so there is no single ENTRYPOINT baked in.
WORKDIR /data
VOLUME ["/data"]

# kvnode's raft/client TCP port and HTTP API/dashboard port; kvgateway's
# HTTP API port. Documented, not restrictive — compose maps whichever
# subset a given service actually uses.
EXPOSE 9000 8080 8090

ENTRYPOINT ["/usr/local/bin/kvnode"]
