FROM golang:alpine AS BUILDER

WORKDIR /app

COPY go.mod go.sum* ./

RUN go mod download

COPY . .

# make sure deps are in sync, then build
RUN go mod tidy && CGO_ENABLED=0 GOOS=linux go build -o build .


FROM alpine AS RUNNER

WORKDIR /app

COPY --from=BUILDER /app/build .

ENTRYPOINT ["./build"]

