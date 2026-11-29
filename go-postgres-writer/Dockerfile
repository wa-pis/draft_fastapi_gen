FROM golang:1.27.4-alpine AS builder
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY *.go schema.sql openapi.json ./
COPY internal ./internal
ARG GO_BUILD_TAGS=""
RUN CGO_ENABLED=0 go build -tags="$GO_BUILD_TAGS" -trimpath -ldflags='-s -w' -o /go-postgres-writer .

FROM alpine:3.24
RUN apk add --no-cache ca-certificates \
    && addgroup -g 10001 writer \
    && adduser -D -H -u 10001 -G writer writer
COPY --from=builder /go-postgres-writer /go-postgres-writer
USER 10001:10001
EXPOSE 8080
ENTRYPOINT ["/go-postgres-writer"]
CMD ["serve", "--host", "0.0.0.0", "--port", "8080"]
