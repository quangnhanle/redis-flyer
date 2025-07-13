package replication

import (
	"bufio"
	"crypto/rand"
	"encoding/hex"
	"net"
)

// Initializes replication. On a replica, performs the handshake and returns the master
// connection with its buffered reader.
func InitializeReplication() (net.Conn, *bufio.Reader) {
	if SERVER_CONFIG.IsReplica {
		return replicaHandshake()
	}

	SERVER_CONFIG.MasterReplicationID = generateMasterReplicationID()
	return nil, nil
}

// Generates a pseudo-random 40-character hex replication ID for the master server.
func generateMasterReplicationID() string {
	bytes := make([]byte, 20)
	_, err := rand.Read(bytes)
	if err != nil {
		return "8371b4fb1155b71f4a04d3e1bc3e18c4a990aeeb"
	}
	return hex.EncodeToString(bytes)
}
