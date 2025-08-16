package commands

import (
	"fmt"
	"net"
	"strings"

	"github.com/nhanlq/redis-go/app/persistence"
	"github.com/nhanlq/redis-go/app/protocol"
	"github.com/nhanlq/redis-go/app/replication"
)

// Handler for a COMMAND command
func commandHandler(conn net.Conn, command []string) {
	write(conn, protocol.ArrayHeader(0))
}

// PING command
func ping(conn net.Conn, inSubscribedMode bool) {
	if inSubscribedMode {
		write(conn, protocol.ToArray([]string{"PONG", ""}))
	} else {
		write(conn, protocol.ToSimpleString("PONG"))
	}
}

// ECHO command
func echo(conn net.Conn, command []string) {
	if len(command) != 2 {
		wrongNumberOfArguments(conn, "echo")
		return
	}

	write(conn, protocol.ToBulkString(command[1]))
}

// Handler for a CONFIG command
func configHandler(conn net.Conn, command []string) {
	if len(command) < 2 {
		invalidCommand(conn, command)
		return
	}

	switch strings.ToLower(command[1]) {
	case "get":
		configGet(conn, command)
	default:
		invalidCommand(conn, command)
	}
}

// CONFIG GET command
func configGet(conn net.Conn, command []string) {
	if len(command) <= 2 {
		wrongNumberOfArguments(conn, "config|get")
		return
	}

	var configParams []string
	for i := 2; i < len(command); i++ {
		switch strings.ToLower(command[i]) {
		case "dir":
			configParams = append(configParams, "dir", persistence.RDB_DIR)
		case "dbfilename":
			configParams = append(configParams, "dbfilename", persistence.RDB_FILENAME)
		}
	}

	write(conn, protocol.ToArray(configParams))
}

// Handler for an INFO command
func infoHandler(conn net.Conn, command []string) {
	section := ""
	if len(command) >= 2 {
		section = strings.ToLower(command[1])
	}

	switch section {
	case "", "replication":
		infoReplication(conn)
	default:
		write(conn, protocol.ToBulkString(""))
	}
}

// INFO REPLICATION command
func infoReplication(conn net.Conn) {
	replicationInfo := "# Replication\r\n"
	if replication.SERVER_CONFIG.IsReplica {
		replicationInfo += "role:slave\r\n"
		replicationInfo += fmt.Sprintf("master_host:%s\r\n", replication.SERVER_CONFIG.MasterHost)
		replicationInfo += fmt.Sprintf("master_port:%s\r\n", replication.SERVER_CONFIG.MasterPort)
	} else {
		replicationInfo += "role:master\r\n"
		replicationInfo += fmt.Sprintf("connected_slaves:%d\r\n", replication.NumReplicas())
		replicationInfo += fmt.Sprintf("master_replid:%s\r\n", replication.SERVER_CONFIG.MasterReplicationID)
		replicationInfo += fmt.Sprintf("master_repl_offset:%d\r\n", replication.GetMasterReplicationOffset())
	}

	write(conn, protocol.ToBulkString(replicationInfo))
}

// SAVE command
func save(conn net.Conn) {
	err := persistence.DumpToRDB()
	if err != nil {
		write(conn, protocol.ToSimpleError("ERR failed to save RDB file: "+err.Error()))
		return
	}

	write(conn, protocol.ToSimpleString("OK"))
}
