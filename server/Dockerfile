# syntax=docker/dockerfile:1
FROM golang:1.26.11-alpine3.24@sha256:ecb67f987aa1a57794c91d19ade7ae0209f2f0f5496aaef9e6ae85ddf92d02ab AS build
RUN apk upgrade --no-cache zlib
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY . .
# The commit, reported as pulse_build_info. The build context has no .git to read.
ARG REVISION=unknown
RUN CGO_ENABLED=0 go build -trimpath -ldflags="-s -w -X main.revision=${REVISION}" -o /pulse .

FROM gcr.io/distroless/static-debian13:nonroot@sha256:8ce6dd87e9823c5b48dcfb2c8604714ccb351ce59607327bcc4957448da279b5
COPY --from=build /pulse /pulse
EXPOSE 8080
# bbolt state; mount a writable volume here (k8s: fsGroup 65532 for nonroot).
VOLUME ["/data"]
USER 65532:65532
ENTRYPOINT ["/pulse"]
