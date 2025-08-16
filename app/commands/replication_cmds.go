package commands

import (
	"fmt"
	"log"
	"net"
	"strconv"
	"strings"
	"time"

	"github.com/nhanlq/redis-go/app/protocol"
	"github.com/nhanlq/redis-go/app/replication"
)

// Handler for a REPLCONF command
func replconfHandler(conn net.Conn, command []string) {
	if len(command) == 1 {
		replconf(conn)
		return
	}

	switch strings.ToLower(command[1]) {
	case "listening-port", "capa":
		replconf(conn)
	case "getack":
		replconfGetAck(conn, command)
	case "ack":
		replconfAck(conn, command)
	default:
		invalidCommand(conn, command)
	}
}

// REPLCONF command
func replconf(conn net.Conn) {
	write(conn, protocol.ToSimpleString("OK"))
}

// REPLCONF GETACK command
func replconfGetAck(conn net.Conn, command []string) {
	if !replication.SERVER_CONFIG.IsReplica {
		invalidCommand(conn, command)
		return
	}

	offset := replication.GetMasterReplicationOffset()
	alwaysWrite(conn, protocol.ToArray([]string{"REPLCONF", "ACK", strconv.Itoa(offset)}))
}

// REPLCONF ACK command
func replconfAck(conn net.Conn, ack []string) {
	if len(ack) != 3 {
		log.Println("Error parsing REPLCONF ACK from replica")
		return
	}

	numBytesAcknowledged, err := strconv.Atoi(ack[2])
	if err != nil {
		log.Println("Error parsing number of command bytes acknowledged by replica:", err.Error())
		return
	}

	replication.UpdateReplicaAcknowledgedOffset(conn, numBytesAcknowledged)
}

// PSYNC command
func psync(conn net.Conn, command []string) {
	response := fmt.Sprintf("FULLRESYNC %s %d", replication.SERVER_CONFIG.MasterReplicationID, replication.GetMasterReplicationOffset())
	alwaysWrite(conn, protocol.ToSimpleString(response))

	err := replication.ExecuteFullResync(conn)
	if err != nil {
		return
	}

	replication.AddReplica(conn)
	log.Println("Replica connected:", conn.RemoteAddr())
}

// WAIT command
func wait(conn net.Conn, command []string) {
	if len(command) != 3 {
		wrongNumberOfArguments(conn, "wait")
		return
	}

	numReplicas, err := strconv.Atoi(command[1])
	if err != nil {
		write(conn, protocol.ToSimpleError("ERR value is not an integer or out of range"))
		return
	}

	timeoutMS, err := strconv.Atoi(command[2])
	if err != nil || timeoutMS < 0 {
		write(conn, protocol.ToSimpleError("ERR timeout is not an integer or out of range"))
		return
	}

	write(conn, protocol.ToInteger(waitForReplicaAcknowledgement(numReplicas, timeoutMS)))
}

func waitForReplicaAcknowledgement(numReplicas int, timeoutMS int) int {
	targetOffset := replication.GetMasterReplicationOffset()
	replication.SendGetAckToReplicas()

	var deadline time.Time
	if timeoutMS > 0 {
		deadline = time.Now().Add(time.Duration(timeoutMS) * time.Millisecond)
	}

	for {
		numAcknowledged := replication.CountAcknowledgedReplicas(targetOffset)
		if numAcknowledged >= numReplicas {
			return numAcknowledged
		}
		if !deadline.IsZero() && time.Now().After(deadline) {
			return numAcknowledged
		}

		time.Sleep(10 * time.Millisecond)
	}
}
