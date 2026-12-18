FROM --platform=$BUILDPLATFORM docker.io/library/golang:1.26-bookworm AS build
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY . .
ARG TARGETOS
ARG TARGETARCH
ARG DB3_BUILD_JOBS=2
RUN CGO_ENABLED=0 GOOS="$TARGETOS" GOARCH="$TARGETARCH" go build -p "$DB3_BUILD_JOBS" -mod=readonly -trimpath -o /out/db3-notes ./cmd/db3-notes

FROM docker.io/library/debian:bookworm-slim
RUN apt-get update \
	&& apt-get install -y --no-install-recommends ca-certificates tzdata \
	&& rm -rf /var/lib/apt/lists/*
WORKDIR /app
COPY --from=build /out/db3-notes /app/db3-notes
COPY db3 ./db3
RUN install -d -o 1000 -g 1000 /app/var
USER 1000:1000
ENV HOST=0.0.0.0 PORT=3000
EXPOSE 3000
ENTRYPOINT ["/app/db3-notes"]
