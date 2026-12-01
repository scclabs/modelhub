# Build the manager and modelhub-publish binaries
ARG BASE_IMAGE=golang:1.26
FROM --platform=$BUILDPLATFORM ${BASE_IMAGE} AS builder
ARG TARGETOS
ARG TARGETARCH

WORKDIR /workspace
# api/ is a separate module referenced through a replace directive.
COPY go.mod go.sum ./
COPY api/go.mod api/go.sum api/
RUN go mod download

COPY . .

RUN CGO_ENABLED=0 GOOS=${TARGETOS:-linux} GOARCH=${TARGETARCH} go build -trimpath -ldflags="-s -w" -o manager ./cmd/main.go && \
    CGO_ENABLED=0 GOOS=${TARGETOS:-linux} GOARCH=${TARGETARCH} go build -trimpath -ldflags="-s -w" -o modelhub-publish ./cmd/modelhub-publish

FROM gcr.io/distroless/static:nonroot
LABEL org.opencontainers.image.source=https://github.com/scclabs/modelhub
WORKDIR /
COPY --from=builder /workspace/manager /workspace/modelhub-publish /
USER 65532:65532

ENTRYPOINT ["/manager"]
