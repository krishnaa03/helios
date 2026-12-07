FROM scratch AS certs

FROM golang:1.26-alpine AS build
COPY --from=certs / /usr/local/share/ca-certificates/
RUN apk add --no-cache ca-certificates && update-ca-certificates
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY . .
RUN CGO_ENABLED=0 go build -trimpath -ldflags="-s -w" -o /out/ ./cmd/...

FROM alpine:3.22
RUN apk add --no-cache docker-cli
COPY --from=build /out/ /usr/local/bin/
