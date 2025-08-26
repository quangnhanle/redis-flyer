.PHONY: build run test fmt vet clean

BINARY := redis-go

build:
	go build -o $(BINARY) ./app

run:
	go run ./app

# Run as a replica of a local master on 6379:
#   make run-replica PORT=6380 MASTER="localhost 6379"
run-replica:
	go run ./app --port $(PORT) --replicaof "$(MASTER)"

test:
	go test ./...

fmt:
	go fmt ./...

vet:
	go vet ./...

clean:
	rm -f $(BINARY) $(BINARY).exe
	rm -f redis-data/dump.rdb
	rm -rf redis-data/replica
