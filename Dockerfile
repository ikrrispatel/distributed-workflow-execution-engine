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
ENTRYPOINT ["/usr/local/bin/workflowd"]
