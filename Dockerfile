# All programs of this project in one image, without a shell: "docker run IMAGE indexer".
FROM golang:1.27.5-bookworm AS build
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY cmd cmd
COPY internal internal
RUN CGO_ENABLED=0 go build -trimpath -ldflags="-s -w" -o /out/ ./cmd/indexer ./cmd/fanout ./cmd/reconciler ./cmd/reindexer
RUN CGO_ENABLED=0 go build -trimpath -ldflags="-s -w" -o /backup ./cmd/backup

# The backup needs the tools of the Postgres that it copies.
FROM postgres:18.7-bookworm AS backup
ARG VERSION=unknown
LABEL org.opencontainers.image.version=$VERSION
COPY --from=build /backup /usr/local/bin/backup
USER postgres
ENTRYPOINT ["backup"]

FROM gcr.io/distroless/static-debian13:nonroot AS programs
ARG VERSION=unknown
LABEL org.opencontainers.image.version=$VERSION
COPY --from=build /out/ /usr/local/bin/
