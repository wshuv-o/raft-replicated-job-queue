# GOFLAGS=-p=1 keeps memory use low on a shared machine; drop it if you like.
export GOFLAGS ?= -p=1

.PHONY: test test-long race hunt build cluster demo vet

test:            ## unit tests + 500 simulator seeds + pinned bug seeds
	go test ./...

test-long:       ## 10,000 simulator seeds
	RAFTQ_SEEDS=10000 go test ./sim/ -run TestSimulator -v -timeout 60m

race:            ## race detector on a small seed count (needs cgo)
	RAFTQ_SEEDS=20 go test -race ./...

hunt:            ## search seeds for each injected bug
	RAFTQ_HUNT=2000 go test ./sim/ -run TestHuntBugs -v -timeout 60m

vet:
	go vet ./...

build:
	go build -o bin/raftq ./cmd/raftq

cluster: build   ## 3 nodes on 127.0.0.1:7101-7103 until Ctrl-C
	./bin/raftq cluster

demo: build      ## load + kill the leader + verify no acked job was lost
	./bin/raftq demo
