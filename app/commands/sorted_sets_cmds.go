package commands

import (
	"net"
	"strconv"

	"github.com/nhanlq/redis-go/app/protocol"
	"github.com/nhanlq/redis-go/app/store"
)

// ZADD command
func zadd(conn net.Conn, command []string) {
	if len(command) < 4 || len(command)%2 != 0 {
		wrongNumberOfArguments(conn, "zadd")
		return
	}

	var memberScores []store.MemberScore
	for i := 2; i < len(command); i += 2 {
		score, err := strconv.ParseFloat(command[i], 64)
		if err != nil {
			write(conn, protocol.ToSimpleError("ERR value is not a valid float"))
			return
		}
		memberScores = append(memberScores, store.MemberScore{Member: command[i+1], Score: score})
	}

	numNewMembers, errorResponse, ok := store.ZAdd(command[1], memberScores)
	if !ok {
		write(conn, protocol.ToSimpleError(errorResponse))
		return
	}

	write(conn, protocol.ToInteger(numNewMembers))
}

// ZRANK command
func zrank(conn net.Conn, command []string) {
	if len(command) != 3 {
		wrongNumberOfArguments(conn, "zrank")
		return
	}

	rank, _, memberExists, errorResponse, ok := store.ZRank(command[1], command[2])
	if !ok {
		write(conn, protocol.ToSimpleError(errorResponse))
		return
	}

	if !memberExists {
		write(conn, protocol.ToNullBulkString())
		return
	}

	write(conn, protocol.ToInteger(rank))
}

// ZRANGE command
func zrange(conn net.Conn, command []string) {
	if len(command) != 4 {
		wrongNumberOfArguments(conn, "zrange")
		return
	}

	startIndex, errStart := strconv.Atoi(command[2])
	stopIndex, errStop := strconv.Atoi(command[3])
	if errStart != nil || errStop != nil {
		write(conn, protocol.ToSimpleError("ERR value is not an integer or out of range"))
		return
	}

	members, errorResponse, ok := store.ZRange(command[1], startIndex, stopIndex)
	if !ok {
		write(conn, protocol.ToSimpleError(errorResponse))
		return
	}

	write(conn, protocol.ToArray(members))
}

// ZCARD command
func zcard(conn net.Conn, command []string) {
	if len(command) != 2 {
		wrongNumberOfArguments(conn, "zcard")
		return
	}

	cardinality, errorResponse, ok := store.ZCard(command[1])
	if !ok {
		write(conn, protocol.ToSimpleError(errorResponse))
		return
	}

	write(conn, protocol.ToInteger(cardinality))
}

// ZSCORE command
func zscore(conn net.Conn, command []string) {
	if len(command) != 3 {
		wrongNumberOfArguments(conn, "zscore")
		return
	}

	score, memberExists, errorResponse, ok := store.ZScore(command[1], command[2])
	if !ok {
		write(conn, protocol.ToSimpleError(errorResponse))
		return
	}

	if !memberExists {
		write(conn, protocol.ToNullBulkString())
		return
	}

	write(conn, protocol.ToBulkString(strconv.FormatFloat(score, 'g', -1, 64)))
}

// ZREM command
func zrem(conn net.Conn, command []string) {
	if len(command) < 3 {
		wrongNumberOfArguments(conn, "zrem")
		return
	}

	numRemoved, errorResponse, ok := store.ZRem(command[1], command[2:])
	if !ok {
		write(conn, protocol.ToSimpleError(errorResponse))
		return
	}

	write(conn, protocol.ToInteger(numRemoved))
}
