package commands

import (
	"fmt"
	"log"
	"net"
	"strings"

	"github.com/nhanlq/redis-go/app/protocol"
	"github.com/nhanlq/redis-go/app/pubsub"
	"github.com/nhanlq/redis-go/app/replication"
)

// Commands that modify the store, rejected on a replica unless they arrive from the master.
var WRITE_COMMANDS = map[string]struct{}{
	"set":   {},
	"del":   {},
	"incr":  {},
	"xadd":  {},
	"rpush": {},
	"lpush": {},
	"lpop":  {},
	"blpop": {},
	"zadd":  {},
	"zrem":  {},
}

func executeCommand(command []string, transactionExecuting bool, conn net.Conn) {
	if len(command) == 0 {
		return
	}

	if !transactionExecuting {
		commandHandled := handleTransaction(command, conn)
		if commandHandled {
			return
		}
	}

	commandType := strings.ToLower(command[0])

	inSubscribedMode := pubsub.InSubscribedMode(conn)
	if inSubscribedMode {
		_, ok := pubsub.SUBSCRIBED_MODE_ALLOWED_COMMANDS[commandType]
		if !ok {
			write(conn, protocol.ToSimpleError(fmt.Sprintf("ERR can't execute '%s': only SUBSCRIBE / UNSUBSCRIBE / PING are allowed in this context", commandType)))
			return
		}
	}

	if _, isWriteCommand := WRITE_COMMANDS[commandType]; isWriteCommand && replication.SERVER_CONFIG.IsReplica && !replication.IsMasterConnection(conn) {
		write(conn, protocol.ToSimpleError("READONLY You can't write against a read only replica."))
		return
	}

	switch commandType {
	case "command":
		commandHandler(conn, command)
	case "config":
		configHandler(conn, command)
	case "info":
		infoHandler(conn, command)
	case "replconf":
		replconfHandler(conn, command)
	case "psync":
		psync(conn, command)
	case "wait":
		wait(conn, command)
	case "save":
		save(conn)
	case "ping":
		ping(conn, inSubscribedMode)
	case "echo":
		echo(conn, command)
	case "type":
		typeCommand(conn, command)
	case "get":
		get(conn, command)
	case "set":
		set(conn, command)
	case "del":
		del(conn, command)
	case "keys":
		keys(conn, command)
	case "incr":
		incr(conn, command)
	case "xadd":
		xadd(conn, command)
	case "xrange":
		xrange(conn, command)
	case "xread":
		xread(conn, command)
	case "rpush":
		rpush(conn, command)
	case "lpush":
		lpush(conn, command)
	case "lrange":
		lrange(conn, command)
	case "llen":
		llen(conn, command)
	case "lpop":
		lpop(conn, command)
	case "blpop":
		blpop(conn, command)
	case "subscribe":
		subscribe(conn, command)
	case "unsubscribe":
		unsubscribe(conn, command)
	case "publish":
		publish(conn, command)
	case "zadd":
		zadd(conn, command)
	case "zrank":
		zrank(conn, command)
	case "zrange":
		zrange(conn, command)
	case "zcard":
		zcard(conn, command)
	case "zscore":
		zscore(conn, command)
	case "zrem":
		zrem(conn, command)
	default:
		unknownCommand(conn, command)
	}
}

func handleTransaction(command []string, conn net.Conn) bool {
	switch strings.ToLower(command[0]) {
	case "multi":
		multi(conn)
		return true
	case "exec":
		exec(conn)
		return true
	case "discard":
		discard(conn)
		return true
	}

	transaction, open := getOpenTransaction(conn)
	if open {
		queueCommand(transaction, command, conn)
		return true
	}

	return false
}

func unknownCommand(conn net.Conn, command []string) {
	log.Printf("Unknown command: %s\n", command)
	write(conn, protocol.ToSimpleError("ERR unknown command '"+command[0]+"'"))
}

func invalidCommand(conn net.Conn, command []string) {
	log.Printf("Invalid usage of command: %s\n", command)
	write(conn, protocol.ToSimpleError("ERR invalid usage of command '"+command[0]+"'"))
}

func wrongNumberOfArguments(conn net.Conn, commandName string) {
	write(conn, protocol.ToSimpleError(fmt.Sprintf("ERR wrong number of arguments for '%s' command", commandName)))
}
