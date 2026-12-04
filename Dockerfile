FROM --platform=linux/amd64 golang:1.27
WORKDIR /app

COPY go.mod go.sum ./
RUN go mod download

COPY *.go ./
RUN GOOS=linux GOARCH=amd64 go build -o /ytsaurus-identity-sync

FROM ubuntu:24.04

RUN apt-get update && apt-get install -y --no-install-recommends ca-certificates telnet curl strace lsof less gzip dnsutils gettext-base \
    && rm -rf /var/lib/apt/lists/*
COPY --from=0 /ytsaurus-identity-sync /ytsaurus-identity-sync
CMD ["/ytsaurus-identity-sync"]
