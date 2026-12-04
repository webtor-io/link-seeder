FROM alpine:latest AS certs

# getting certs
RUN apk update && apk upgrade && apk add --no-cache ca-certificates

FROM golang:latest AS build

# set work dir
WORKDIR /app

# copy the source files
COPY . .

# compile linux only
ENV GOOS=linux

ENV CGO_ENABLED=0

# build the binary with debug information removed
RUN go build -ldflags '-w -s' -a -installsuffix cgo -o server .

FROM alpine:latest

# copy our static linked library
COPY --from=build /app/server .

# copy certs
COPY --from=certs /etc/ssl/certs/ca-certificates.crt /etc/ssl/certs/

ENV DATA_DIR=/data

# tell we are exposing our services
EXPOSE 8080 8081 8082 8083

# run it!
CMD ["./server"]
