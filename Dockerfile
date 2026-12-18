FROM golang:1.24 AS build
WORKDIR /src
COPY go.mod ./
COPY . .
RUN CGO_ENABLED=0 go build -trimpath -ldflags="-s -w" -o /out/gateway ./cmd/gateway

FROM gcr.io/distroless/static-debian12:nonroot
COPY --from=build /out/gateway /gateway
COPY config.example.json /etc/llm-gateway/config.json
EXPOSE 8080
USER nonroot
ENTRYPOINT ["/gateway", "-config", "/etc/llm-gateway/config.json"]
