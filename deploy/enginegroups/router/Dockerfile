# syntax=docker/dockerfile:1
# Copyright 2026 The llm-d Authors.
# SPDX-License-Identifier: Apache-2.0

FROM --platform=$BUILDPLATFORM golang:1.27.5 AS build
WORKDIR /src
ADD --checksum=sha256:5de25689be738fcecb720cadaabc1658c26744b3c065173cca42efce67cb5667 \
    https://codeload.github.com/llm-d/llm-d-router/tar.gz/8a9f1668f8fd4f23968b185c9e89ce81c2e9dba9 router.tar.gz
RUN tar -xzf router.tar.gz --strip-components=1
COPY internal/routing/pin/pin.go ./iro/pin/pin.go
COPY deploy/enginegroups/router/main.go.in /iro/main.go
COPY deploy/enginegroups/router/main_test.go.in /iro/main_test.go
COPY deploy/enginegroups/router/pd.yaml /iro/pd.yaml
RUN go test -mod=readonly /iro/main.go /iro/main_test.go && \
    go run -mod=readonly /iro/main.go --validate-config --allow-experimental-plugins=true \
      --pool-name=iro-pd --pool-namespace=default --config-file=/iro/pd.yaml
ARG TARGETARCH
RUN CGO_ENABLED=0 GOOS=linux GOARCH=$TARGETARCH go build -mod=readonly -trimpath \
    -ldflags="-s -w" -o /iro/epp /iro/main.go && \
    CGO_ENABLED=0 GOOS=linux GOARCH=$TARGETARCH go build -mod=readonly -trimpath \
    -ldflags="-s -w" -o /iro/pd-sidecar ./cmd/pd-sidecar

FROM scratch AS runtime
COPY --from=build /etc/ssl/certs/ca-certificates.crt /etc/ssl/certs/ca-certificates.crt
USER 65532:65532

FROM runtime AS sidecar
COPY --from=build /iro/pd-sidecar /app/pd-sidecar
ENTRYPOINT ["/app/pd-sidecar"]

FROM runtime AS picker
COPY --from=build /iro/epp /app/epp
ENTRYPOINT ["/app/epp"]
