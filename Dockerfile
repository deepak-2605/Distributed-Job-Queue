# One image with every binary (server, worker, loadgen, verify, jq); the
# Helm chart and ECS task definitions pick the command. Build once, run
# the same image everywhere.
FROM golang:1.27-alpine AS build
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY . .
ARG VERSION=dev
RUN CGO_ENABLED=0 go build -trimpath -ldflags="-s -w" -o /out/ ./cmd/...

# distroless: no shell, no package manager, runs as a non-root user.
FROM gcr.io/distroless/static-debian12:nonroot
COPY --from=build /out/ /usr/local/bin/
USER nonroot:nonroot
EXPOSE 7070 9090 9091
# CMD, not ENTRYPOINT: ECS task "command" replaces CMD only, so with an
# ENTRYPOINT every task would run the server with the real command as args.
CMD ["/usr/local/bin/server"]
