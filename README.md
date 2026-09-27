# sseproxy-go

A small server-sent events proxy built with the Go standard library. It connects
to one upstream stream, forwards every frame to the client, and keeps counters
for event count, bytes, and elapsed time.

go run . --listen :8080 --upstream http://localhost:9000

Read the stream at http://localhost:8080/events and the live counters at
http://localhost:8080/stats. Pass --stats stats.json to write the same JSON when
the process shuts down.

Tests are table driven: go test ./...
