# One file, two images:
#   docker build --target api    -t dos-api .
#   docker build --target worker -t dos-worker .

# ---------- stage 1: compile (big image with the Go toolchain, thrown away afterwards) ----------
FROM golang:1.27-alpine AS build
WORKDIR /src

# dependencies first: this layer is reused from cache until go.mod/go.sum change
COPY go.mod go.sum ./
RUN go mod download

COPY cmd ./cmd
COPY internal ./internal

# CGO_ENABLED=0 -> static binaries that need no C library, so they run on an almost empty image
RUN CGO_ENABLED=0 go build -trimpath -ldflags="-s -w" -o /out/ ./cmd/api ./cmd/worker

# ---------- stage 2: run (only the binary; no shell, no package manager, non-root user) ----------
FROM gcr.io/distroless/static-debian12:nonroot AS api
COPY --from=build /out/api /api
EXPOSE 8080
ENTRYPOINT ["/api"]

FROM gcr.io/distroless/static-debian12:nonroot AS worker
COPY --from=build /out/worker /worker
ENTRYPOINT ["/worker"]
