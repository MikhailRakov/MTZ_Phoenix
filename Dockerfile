# ====== Build stage ======
FROM golang:1.26-alpine AS builder

WORKDIR /app

# Кеш зависимостей
COPY go.mod go.sum ./
RUN go mod download

COPY . .

# Собираем статический бинарник консьюмера
RUN CGO_ENABLED=0 GOOS=linux go build -ldflags="-w -s" -o /out/consumer ./cmd/consumer

# ====== Runtime stage ======
FROM alpine:3.19

RUN apk add --no-cache ca-certificates \
    && adduser -D -u 1000 appuser

WORKDIR /app

COPY --from=builder /out/consumer /app/consumer

RUN mkdir -p /app/data && chown -R appuser:appuser /app

USER appuser

CMD ["/app/consumer", "-queue"]
