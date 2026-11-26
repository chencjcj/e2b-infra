ARG GOLANG_VERSION=1.25.4
ARG ALPINE_VERSION=3.22

FROM golang:${GOLANG_VERSION}-alpine${ALPINE_VERSION} AS builder

# 国内构建建议用 goproxy.cn，海外可覆盖: --build-arg GOPROXY=https://proxy.golang.org,direct
ARG GOPROXY=https://goproxy.cn,direct
ARG GOSUMDB=sum.golang.google.cn
ENV GOPROXY=${GOPROXY}
ENV GOSUMDB=${GOSUMDB}
ENV GO111MODULE=on

RUN apk add --no-cache make git

# Cached dependency download (context is repo root)
WORKDIR /build/packages/shared
COPY packages/shared/go.mod packages/shared/go.sum ./
RUN go mod download

WORKDIR /build/packages/db
COPY packages/db/go.mod packages/db/go.sum ./
RUN go mod download

WORKDIR /build/packages/warmup-service
# go.sum may be missing when using local replace; go mod download will resolve
COPY packages/warmup-service/go.mod ./
RUN go mod download

# Copy source
WORKDIR /build

COPY packages/shared/ ./packages/shared/
COPY packages/db/ ./packages/db/
COPY packages/warmup-service/cmd/ ./packages/warmup-service/cmd/
COPY packages/warmup-service/internal/ ./packages/warmup-service/internal/

WORKDIR /build/packages/warmup-service

RUN go mod tidy

RUN CGO_ENABLED=0 go build -o bin/warmup-service ./cmd/server

RUN chmod +x bin/warmup-service

FROM alpine:${ALPINE_VERSION}

# ca-certificates for HTTPS; wget for healthcheck
RUN apk add --no-cache ca-certificates wget

COPY --from=builder /build/packages/warmup-service/bin/warmup-service /usr/local/bin/warmup-service

ENV GIN_MODE=release

EXPOSE 8080

ENTRYPOINT ["/usr/local/bin/warmup-service"]
