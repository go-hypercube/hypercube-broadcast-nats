module github.com/go-hypercube/hypercube-broadcast-nats

go 1.27.5

require (
	github.com/go-hypercube/hypercube-broadcast v0.2.2-0.20261230120639-c1aa62cfa069
	github.com/nats-io/nats.go v1.56.0
)

require (
	github.com/go-hypercube/go-hypercube v0.0.0-20261230120421-330120d09b00 // indirect
	github.com/klauspost/compress v1.20.0 // indirect
	github.com/nats-io/nkeys v0.4.16 // indirect
	github.com/nats-io/nuid v1.0.1 // indirect
	golang.org/x/crypto v0.58.0 // indirect
	golang.org/x/sys v0.49.0 // indirect
)

replace github.com/go-hypercube/hypercube-broadcast => ../hypercube-broadcast

replace github.com/go-hypercube/go-hypercube => ../go-hypercube
