package commands

import (
	"net"
	"strconv"
	"time"

	"github.com/nhanlq/redis-go/app/protocol"
	"github.com/nhanlq/redis-go/app/replication"
	"github.com/nhanlq/redis-go/app/store"
)

// RPUSH command
func rpush(conn net.Conn, command []string) {
	if len(command) < 3 {
		wrongNumberOfArguments(conn, "rpush")
		return
	}

	newListLength, errorResponse, ok := store.RPush(command[1], command[2:])
	if !ok {
		write(conn, protocol.ToSimpleError(errorResponse))
		return
	}

	write(conn, protocol.ToInteger(newListLength))
}

// LPUSH command
func lpush(conn net.Conn, command []string) {
	if len(command) < 3 {
		wrongNumberOfArguments(conn, "lpush")
		return
	}

	newListLength, errorResponse, ok := store.LPush(command[1], command[2:])
	if !ok {
		write(conn, protocol.ToSimpleError(errorResponse))
		return
	}

	write(conn, protocol.ToInteger(newListLength))
}

// LRANGE command
func lrange(conn net.Conn, command []string) {
	if len(command) != 4 {
		wrongNumberOfArguments(conn, "lrange")
		return
	}

	startIndex, errStart := strconv.Atoi(command[2])
	stopIndex, errStop := strconv.Atoi(command[3])
	if errStart != nil || errStop != nil {
		write(conn, protocol.ToSimpleError("ERR value is not an integer or out of range"))
		return
	}

	elements, errorResponse, ok := store.LRange(command[1], startIndex, stopIndex)
	if !ok {
		write(conn, protocol.ToSimpleError(errorResponse))
		return
	}

	write(conn, protocol.ToArray(elements))
}

// LLEN command
func llen(conn net.Conn, command []string) {
	if len(command) != 2 {
		wrongNumberOfArguments(conn, "llen")
		return
	}

	listLength, errorResponse, ok := store.LLen(command[1])
	if !ok {
		write(conn, protocol.ToSimpleError(errorResponse))
		return
	}

	write(conn, protocol.ToInteger(listLength))
}

// LPOP command
func lpop(conn net.Conn, command []string) {
	if len(command) != 2 && len(command) != 3 {
		wrongNumberOfArguments(conn, "lpop")
		return
	}

	popCount, hasCount := 1, false
	if len(command) == 3 {
		hasCount = true
		count, err := strconv.Atoi(command[2])
		if err != nil || count < 0 {
			write(conn, protocol.ToSimpleError("ERR value is out of range, must be positive"))
			return
		}
		popCount = count
	}

	poppedElements, errorResponse, ok := store.LPop(command[1], popCount)
	if !ok {
		write(conn, protocol.ToSimpleError(errorResponse))
		return
	}

	if hasCount {
		if len(poppedElements) == 0 {
			write(conn, protocol.ToNullArray())
		} else {
			write(conn, protocol.ToArray(poppedElements))
		}
		return
	}

	if len(poppedElements) == 0 {
		write(conn, protocol.ToNullBulkString())
	} else {
		write(conn, protocol.ToBulkString(poppedElements[0]))
	}
}

// BLPOP command
func blpop(conn net.Conn, command []string) {
	if len(command) < 3 {
		wrongNumberOfArguments(conn, "blpop")
		return
	}

	listKeys := command[1 : len(command)-1]
	timeoutSec, err := strconv.ParseFloat(command[len(command)-1], 64)
	if err != nil || timeoutSec < 0 {
		write(conn, protocol.ToSimpleError("ERR timeout is not a float or out of range"))
		return
	}

	_, inTransaction := getOpenTransaction(conn)

	poppedValue, poppedKey, popped, errorResponse, ok := store.BLPop(listKeys, time.Duration(timeoutSec*float64(time.Second)), inTransaction)
	if !ok {
		write(conn, protocol.ToSimpleError(errorResponse))
		return
	}

	if !popped {
		write(conn, protocol.ToNullArray())
		return
	}

	write(conn, protocol.ToArray([]string{poppedKey, poppedValue}))
	replication.PropagateRaw([]byte(protocol.ToArray([]string{"LPOP", poppedKey, "1"})))
}
