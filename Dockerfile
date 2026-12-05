# syntax=docker/dockerfile:1
FROM golang:1.22-alpine AS build
WORKDIR /src
COPY go.mod ./
RUN go mod download
COPY . .
RUN CGO_ENABLED=0 go build -trimpath -ldflags="-s -w" -o /out/ ./cmd/...

FROM alpine:3.20
RUN adduser -D -u 10001 raftkv && mkdir /data && chown raftkv /data
COPY --from=build /out/raftkv-server /out/raftkv-cli /usr/local/bin/
USER raftkv
VOLUME /data
EXPOSE 7000
ENTRYPOINT ["raftkv-server"]
