FROM golang:1.26-alpine AS build
WORKDIR /src
COPY . .
RUN CGO_ENABLED=0 go build -o /kvnode .
FROM alpine:3.22
COPY --from=build /kvnode /usr/local/bin/kvnode
WORKDIR /data
ENTRYPOINT ["kvnode"]
