FROM golang:1.23-alpine AS build
WORKDIR /src
COPY go.mod ./
COPY store ./store
COPY cmd ./cmd
RUN CGO_ENABLED=0 go build -o /quorum-store ./cmd/quorum-store

FROM alpine:3.20
RUN apk add --no-cache iptables curl
COPY --from=build /quorum-store /usr/local/bin/quorum-store
ENTRYPOINT ["quorum-store"]
