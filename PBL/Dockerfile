# Stage 1: Build stage
FROM golang:1.22-alpine AS builder

RUN apk add --no-cache git

WORKDIR /app

# Copia os arquivos de código para o container
COPY . .

# Argumento de build para definir o binário alvo (broker, drone ou sensor)
ARG APP_TYPE

# Compilação condicional baseada no tipo de aplicação para evitar colisão de func main()
# Compilação condicional baseada no tipo de aplicação para evitar colisão de func main()
RUN if [ "$APP_TYPE" = "broker" ]; then \
        go build -o service main.go models.go server.go mission_monitor.go; \
    elif [ "$APP_TYPE" = "drone" ]; then \
        go build -o service drone/drone.go; \
    elif [ "$APP_TYPE" = "sensor" ]; then \
        go build -o service sensor/sensor.go; \
    else \
        echo "Erro: APP_TYPE inválido ($APP_TYPE)" && exit 1; \
    fi
    
# Stage 2: Final runtime stage
FROM alpine:latest
RUN apk add --no-cache ca-certificates

WORKDIR /root/

# Copia o binário compilado a partir do builder stage
COPY --from=builder /app/service .

# Executa o serviço correspondente
CMD ["./service"]