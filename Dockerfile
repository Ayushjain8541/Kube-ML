FROM --platform=$BUILDPLATFORM golang:1.25.11 AS build
ARG TARGETOS
ARG TARGETARCH
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY api/ api/
COPY internal/ internal/
COPY cmd/controller/ cmd/controller/
COPY cmd/pod-gate/ cmd/pod-gate/
RUN CGO_ENABLED=0 GOOS=$TARGETOS GOARCH=$TARGETARCH go build -trimpath -o /controller ./cmd/controller
RUN CGO_ENABLED=0 GOOS=$TARGETOS GOARCH=$TARGETARCH go build -trimpath -o /pod-gate ./cmd/pod-gate

FROM gcr.io/distroless/static-debian12:nonroot
COPY --from=build /controller /controller
COPY --from=build /pod-gate /pod-gate
USER 65532:65532
ENTRYPOINT ["/controller"]
