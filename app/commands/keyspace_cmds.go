package commands

import (
	"net"
	"strconv"
	"strings"
	"time"

	"github.com/nhanlq/redis-go/app/protocol"
	"github.com/nhanlq/redis-go/app/store"
)

// GET command
func get(conn net.Conn, command []string) {
	if len(command) != 2 {
		wrongNumberOfArguments(conn, "get")
		return
	}

	value, found, errorResponse := store.Get(command[1])
	if errorResponse != "" {
		write(conn, protocol.ToSimpleError(errorResponse))
		return
	}
	if !found {
		write(conn, protocol.ToNullBulkString())
		return
	}

	write(conn, protocol.ToBulkString(value))
}

// SET command
func set(conn net.Conn, command []string) {
	if len(command) != 3 && len(command) != 5 {
		wrongNumberOfArguments(conn, "set")
		return
	}

	expiresAt := time.Time{}
	if len(command) == 5 {
		var ttlUnit time.Duration
		switch strings.ToLower(command[3]) {
		case "ex":
			ttlUnit = time.Second
		case "px":
			ttlUnit = time.Millisecond
		default:
			write(conn, protocol.ToSimpleError("ERR syntax error"))
			return
		}

		ttl, err := strconv.Atoi(command[4])
		if err != nil || ttl <= 0 {
			write(conn, protocol.ToSimpleError("ERR invalid expire time in 'set' command"))
			return
		}

		expiresAt = time.Now().Add(time.Duration(ttl) * ttlUnit)
	}

	store.Set(command[1], command[2], expiresAt)
	write(conn, protocol.ToSimpleString("OK"))
}

// DEL command
func del(conn net.Conn, command []string) {
	if len(command) < 2 {
		wrongNumberOfArguments(conn, "del")
		return
	}

	numDeleted := 0
	for _, key := range command[1:] {
		if store.DeleteKey(key) {
			numDeleted++
		}
	}

	write(conn, protocol.ToInteger(numDeleted))
}

// KEYS command
func keys(conn net.Conn, command []string) {
	if len(command) != 2 {
		wrongNumberOfArguments(conn, "keys")
		return
	}

	write(conn, protocol.ToArray(store.Keys(command[1])))
}

// INCR command
func incr(conn net.Conn, command []string) {
	if len(command) != 2 {
		wrongNumberOfArguments(conn, "incr")
		return
	}

	newValue, errorResponse, ok := store.Incr(command[1])
	if !ok {
		write(conn, protocol.ToSimpleError(errorResponse))
		return
	}

	write(conn, protocol.ToInteger(newValue))
}

// TYPE command
func typeCommand(conn net.Conn, command []string) {
	if len(command) != 2 {
		wrongNumberOfArguments(conn, "type")
		return
	}

	keyType, ok := store.Type(command[1])
	if !ok {
		write(conn, protocol.ToSimpleString("none"))
		return
	}

	write(conn, protocol.ToSimpleString(keyType))
}
