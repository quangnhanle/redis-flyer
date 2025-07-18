package replication

import (
	"log"
	"net"
	"strconv"
	"strings"

	"github.com/nhanlq/redis-go/app/persistence"
	"github.com/nhanlq/redis-go/app/protocol"
)

// Commands propagated verbatim to replicas. Non-deterministic commands (XADD *, BLPOP)
// are instead propagated in a rewritten form by their handlers.
var COMMANDS_TO_PROPAGATE = map[string]struct{}{
	"set":   {},
	"del":   {},
	"incr":  {},
	"rpush": {},
	"lpush": {},
	"lpop":  {},
	"zadd":  {},
	"zrem":  {},
}

// Sends the master's RDB file to the replica, prefixed with its length as $<length>\r\n.
func ExecuteFullResync(conn net.Conn) error {
	rdbFileBytes := persistence.GetRDBBytes()
	payload := append([]byte(protocol.BULK_STRING+strconv.Itoa(len(rdbFileBytes))+"\r\n"), rdbFileBytes...)

	_, err := conn.Write(payload)
	if err != nil {
		log.Println("Error writing RDB file to replica:", err.Error())
	}
	return err
}

// Propagates the command to all replicas, if it is one propagated verbatim.
func PropagateCommand(commandName string, commandBytes []byte) {
	_, ok := COMMANDS_TO_PROPAGATE[strings.ToLower(commandName)]
	if !ok {
		return
	}

	PropagateRaw(commandBytes)
}

// Propagates pre-encoded command bytes to all replicas unconditionally.
func PropagateRaw(commandBytes []byte) {
	if SERVER_CONFIG.IsReplica {
		return
	}

	for _, replica := range getReplicas() {
		_, err := replica.Conn.Write(commandBytes)
		if err != nil {
			log.Println("Error propagating command to replica:", err.Error())
			RemoveReplica(replica.Conn)
		}
	}
	addToMasterReplicationOffset(len(commandBytes))
}

// Sends the REPLCONF GETACK command to the replicas, intending to verify replication offsets
func SendGetAckToReplicas() {
	getAckCommand := protocol.ToArray([]string{"REPLCONF", "GETACK", "*"})
	for _, replica := range getReplicas() {
		_, err := replica.Conn.Write([]byte(getAckCommand))
		if err != nil {
			log.Println("Error sending REPLCONF GETACK command to replica:", err.Error())
			RemoveReplica(replica.Conn)
		}
	}
	addToMasterReplicationOffset(len(getAckCommand))
}
