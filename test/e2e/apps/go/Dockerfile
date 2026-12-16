FROM golang:1.27.5-bookworm AS build
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY main.go ./
RUN CGO_ENABLED=0 go build -o /app main.go
FROM golang:1.27.5-bookworm
COPY --from=build /app /app
ENTRYPOINT ["/app"]

