FROM golang:1.22-alpine AS builder
WORKDIR /app
RUN apk add --no-cache git
COPY go.mod go.sum ./
RUN go mod download
COPY . .
RUN CGO_ENABLED=0 go build -o /service ./cmd/service && \
    CGO_ENABLED=0 go build -o /producer ./cmd/producer

FROM alpine:3.19
COPY --from=builder /service /service
COPY --from=builder /producer /producer
CMD ["/service"]
