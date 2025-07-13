package replication

import (
	"net"
	"strings"
	"sync"
)

// Stores the configuration of the current running server
var SERVER_CONFIG = ServerConfig{
	Port:                    "6379",
	IsReplica:               false,
	MasterHost:              "",
	MasterPort:              "",
	MasterReplicationID:     "",
	MasterReplicationOffset: 0,
	MasterConn:              nil,
	Replicas:                []*Replica{},
}

// Guards the mutable replication state, accessed from multiple connection handlers.
var mu sync.Mutex

// Updates the server configuration from the running port and optional master to replicate.
func UpdateServerConfig(port string, replicaOf string) {
	SERVER_CONFIG.Port = port
	if len(replicaOf) > 0 {
		replicaOfInfo := strings.Split(replicaOf, " ")
		if len(replicaOfInfo) != 2 {
			return
		}
		SERVER_CONFIG.IsReplica = true
		SERVER_CONFIG.MasterHost = replicaOfInfo[0]
		SERVER_CONFIG.MasterPort = replicaOfInfo[1]
	}
}

// Determines whether the given connection is this replica's connection to its master
func IsMasterConnection(conn net.Conn) bool {
	return SERVER_CONFIG.MasterConn != nil && conn == SERVER_CONFIG.MasterConn
}

// Returns the current replication offset
func GetMasterReplicationOffset() int {
	mu.Lock()
	defer mu.Unlock()

	return SERVER_CONFIG.MasterReplicationOffset
}

func addToMasterReplicationOffset(numBytes int) {
	mu.Lock()
	defer mu.Unlock()

	SERVER_CONFIG.MasterReplicationOffset += numBytes
}

// Registers a new replica connected to this master server
func AddReplica(conn net.Conn) *Replica {
	mu.Lock()
	defer mu.Unlock()

	replica := &Replica{Conn: conn, LastAcknowledgedReplicationOffset: 0}
	SERVER_CONFIG.Replicas = append(SERVER_CONFIG.Replicas, replica)
	return replica
}

// Removes the replica associated with the given connection, if one exists.
func RemoveReplica(conn net.Conn) {
	mu.Lock()
	defer mu.Unlock()

	newReplicas := make([]*Replica, 0, len(SERVER_CONFIG.Replicas))
	for _, replica := range SERVER_CONFIG.Replicas {
		if replica.Conn != conn {
			newReplicas = append(newReplicas, replica)
		}
	}
	SERVER_CONFIG.Replicas = newReplicas
}

// Returns the number of replicas currently connected to this master server
func NumReplicas() int {
	mu.Lock()
	defer mu.Unlock()

	return len(SERVER_CONFIG.Replicas)
}

// Returns a snapshot of the replicas currently connected to this master server
func getReplicas() []*Replica {
	mu.Lock()
	defer mu.Unlock()

	replicas := make([]*Replica, len(SERVER_CONFIG.Replicas))
	copy(replicas, SERVER_CONFIG.Replicas)
	return replicas
}

// Records the replication offset acknowledged by the replica on the given connection
func UpdateReplicaAcknowledgedOffset(conn net.Conn, offset int) {
	mu.Lock()
	defer mu.Unlock()

	for _, replica := range SERVER_CONFIG.Replicas {
		if replica.Conn == conn {
			replica.LastAcknowledgedReplicationOffset = offset
			return
		}
	}
}

// Counts the replicas that have acknowledged up to at least the given target offset.
func CountAcknowledgedReplicas(targetOffset int) int {
	mu.Lock()
	defer mu.Unlock()

	numAcknowledged := 0
	for _, replica := range SERVER_CONFIG.Replicas {
		if replica.LastAcknowledgedReplicationOffset >= targetOffset {
			numAcknowledged++
		}
	}
	return numAcknowledged
}
