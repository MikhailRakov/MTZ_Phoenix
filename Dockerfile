# ====== Build stage ======
FROM golang:1.24-alpine AS builder

WORKDIR /app

# Кеш зависимостей
COPY go.mod go.sum ./
RUN go mod download

COPY . .

# Собираем статические бинарники API и консьюмера
RUN CGO_ENABLED=0 GOOS=linux go build -ldflags="-w -s" -o /out/api ./cmd/api && \
    CGO_ENABLED=0 GOOS=linux go build -ldflags="-w -s" -o /out/consumer ./cmd/consumer

# ====== Runtime stage ======
FROM alpine:3.19

RUN adduser -D -u 1000 appuser

WORKDIR /app

COPY --from=builder /out/api /app/api
COPY --from=builder /out/consumer /app/consumer

RUN mkdir -p /app/data && chown -R appuser:appuser /app

USER appuser

# 8081 — API, 9090 — метрики консьюмера
EXPOSE 8081 9090

# По умолчанию — API; для консьюмера задайте command: ["/app/consumer"]
CMD ["/app/api"]
