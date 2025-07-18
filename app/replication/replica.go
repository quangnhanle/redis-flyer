package replication

import (
	"bufio"
	"log"
	"net"
	"os"
	"path/filepath"
	"strconv"
	"strings"

	"github.com/nhanlq/redis-go/app/persistence"
	"github.com/nhanlq/redis-go/app/protocol"
)

const NETWORK string = "tcp"

const INCOMING_RDB_FILE_PATH = "./redis-data/replica/incoming_rdb.rdb"

// Advances the replica's replication offset by the number of command bytes from the master.
func UpdateReplicationOffsetOnReplica(conn net.Conn, numCommandBytes int) {
	if SERVER_CONFIG.IsReplica && IsMasterConnection(conn) {
		addToMasterReplicationOffset(numCommandBytes)
	}
}

// Performs the PING / REPLCONF / PSYNC handshake with the master, reads its RDB file into
// the store, and returns the master connection with its buffered reader.
func replicaHandshake() (net.Conn, *bufio.Reader) {
	conn, err := net.Dial(NETWORK, SERVER_CONFIG.MasterHost+":"+SERVER_CONFIG.MasterPort)
	if err != nil {
		log.Println("Failed to connect to master from replica:", err.Error())
		os.Exit(1)
	}

	reader := bufio.NewReader(conn)

	sendHandshakeCommand(conn, reader, []string{"PING"}, "+PONG")
	sendHandshakeCommand(conn, reader, []string{"REPLCONF", "listening-port", SERVER_CONFIG.Port}, "+OK")
	sendHandshakeCommand(conn, reader, []string{"REPLCONF", "capa", "eof", "capa", "psync2"}, "+OK")
	fullResyncResponse := sendHandshakeCommand(conn, reader, []string{"PSYNC", "?", "-1"}, "+FULLRESYNC")

	processFullResyncResponse(fullResyncResponse)
	readRDBFileFromMaster(reader)

	SERVER_CONFIG.MasterConn = conn
	return conn, reader
}

func sendHandshakeCommand(conn net.Conn, reader *bufio.Reader, command []string, expectedResponsePrefix string) string {
	_, err := conn.Write([]byte(protocol.ToArray(command)))
	if err != nil {
		conn.Close()
		log.Fatalf("Failed to send %v to master server during replica handshake: %s", command, err.Error())
	}

	response, err := protocol.ReadLine(reader)
	if err != nil || !strings.HasPrefix(response, expectedResponsePrefix) {
		conn.Close()
		log.Fatalf("Unexpected response to %v from master server during replica handshake: %q", command, response)
	}

	return response
}

// Adopts the master's replication ID and offset from its +FULLRESYNC response.
func processFullResyncResponse(response string) {
	parts := strings.Split(strings.TrimPrefix(response, "+"), " ")
	if len(parts) != 3 {
		log.Println("Malformed FULLRESYNC response from master:", response)
		return
	}

	SERVER_CONFIG.MasterReplicationID = parts[1]
	offset, err := strconv.Atoi(parts[2])
	if err != nil {
		log.Println("Malformed FULLRESYNC offset from master:", parts[2])
		return
	}
	SERVER_CONFIG.MasterReplicationOffset = offset
}

// Reads the master's RDB file from the reader and persists it into the store.
func readRDBFileFromMaster(reader *bufio.Reader) {
	rdbBytes, err := protocol.ReadRDBPayload(reader)
	if err != nil {
		log.Fatal("Error reading RDB file from master Redis server:", err.Error())
	}

	err = os.MkdirAll(filepath.Dir(INCOMING_RDB_FILE_PATH), 0755)
	if err != nil {
		log.Fatal("Error creating directory for incoming RDB file from master Redis server:", err.Error())
	}

	err = os.WriteFile(INCOMING_RDB_FILE_PATH, rdbBytes, 0644)
	if err != nil {
		log.Fatal("Error writing incoming RDB file from master Redis server:", err.Error())
	}

	persistence.PersistFromRDB(INCOMING_RDB_FILE_PATH)
}
