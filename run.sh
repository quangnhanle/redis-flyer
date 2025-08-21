#!/bin/sh

# Runs the Redis server. Any arguments are forwarded to the server binary, e.g.:
#   ./run.sh --port 6380 --replicaof "localhost 6379"

set -e

exec go run ./app "$@"
