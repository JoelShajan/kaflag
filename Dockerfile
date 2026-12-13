FROM --platform=$BUILDPLATFORM golang:1.27.4-alpine@sha256:70bd7ddea8b6cbe5d6943cde279d6b67feb10cc924fb9100d1d8757c1575b280 AS builder
WORKDIR /app
COPY go.mod go.sum ./
RUN go mod download
COPY . .
ENV CGO_ENABLED=0
ARG TARGETOS=linux
ARG TARGETARCH
ARG VERSION=dev
ARG BUILD_DATE=unknown
ARG REVISION=unknown
RUN --mount=type=cache,target=/root/.cache/go-build mkdir -p /out && go run ./scripts/notices.go "$TARGETOS" "$TARGETARCH" > /out/THIRD_PARTY_NOTICES.txt
RUN --mount=type=cache,target=/root/.cache/go-build APP=github.com/JoelShajan/kaflag/internal/app && \
    GOOS=$TARGETOS GOARCH=$TARGETARCH go build -trimpath \
    -ldflags="-s -w -X $APP.Version=$VERSION -X $APP.BuildDate=$BUILD_DATE -X $APP.Revision=$REVISION" \
    -o /out/kaflag ./cmd/kaflag
RUN --mount=type=cache,target=/root/.cache/go-build GOOS=$TARGETOS GOARCH=$TARGETARCH go build -trimpath -ldflags="-s -w" -o /out/kaflag-load ./cmd/kaflag-load

FROM gcr.io/distroless/static-debian13:nonroot@sha256:8ce6dd87e9823c5b48dcfb2c8604714ccb351ce59607327bcc4957448da279b5 AS base
COPY LICENSE /usr/share/doc/kaflag/LICENSE
COPY --from=builder /out/THIRD_PARTY_NOTICES.txt /usr/share/doc/kaflag/
USER nonroot:nonroot

FROM base AS load
COPY --from=builder /out/kaflag-load /usr/local/bin/kaflag-load
ENTRYPOINT ["/usr/local/bin/kaflag-load"]

FROM base AS runtime
ARG VERSION=dev
ARG BUILD_DATE=unknown
ARG REVISION=unknown
LABEL org.opencontainers.image.source="https://github.com/JoelShajan/kaflag" \
      org.opencontainers.image.licenses="MIT" \
      org.opencontainers.image.version=$VERSION \
      org.opencontainers.image.created=$BUILD_DATE \
      org.opencontainers.image.revision=$REVISION
WORKDIR /
COPY --from=builder /out/kaflag /usr/local/bin/kaflag
COPY config.example.yaml /etc/kaflag/config.yaml
EXPOSE 8000
ENTRYPOINT ["/usr/local/bin/kaflag"]
CMD ["-config", "/etc/kaflag/config.yaml"]
