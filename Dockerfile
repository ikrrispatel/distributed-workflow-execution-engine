FROM golang:1.27-alpine AS build
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY . .
RUN CGO_ENABLED=0 go build -trimpath -ldflags='-s -w' -o /out/workflowd ./cmd/workflowd && \
    CGO_ENABLED=0 go build -trimpath -ldflags='-s -w' -o /out/wfscheduler ./cmd/wfscheduler && \
    CGO_ENABLED=0 go build -trimpath -ldflags='-s -w' -o /out/wfworker ./cmd/wfworker && \
    CGO_ENABLED=0 go build -trimpath -ldflags='-s -w' -o /out/wfctl ./cmd/wfctl
FROM alpine:3.22
RUN addgroup -S workflow && adduser -S -G workflow workflow
COPY --from=build /out/ /usr/local/bin/
USER workflow
HEALTHCHECK --interval=10s --timeout=3s --start-period=5s CMD wget -q -O - http://127.0.0.1:8080/healthz || exit 1
ENTRYPOINT ["/usr/local/bin/workflowd"]
