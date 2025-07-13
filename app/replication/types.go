package replication

import "net"

// Represents the configuration of a Redis server
type ServerConfig struct {
	Port                    string
	IsReplica               bool
	MasterHost              string
	MasterPort              string
	MasterReplicationID     string
	MasterReplicationOffset int      // On a replica: number of command bytes processed from the master
	MasterConn              net.Conn // On a replica: the connection to the master server
	Replicas                []*Replica
}

// Represents a replica Redis server connected to this master
type Replica struct {
	Conn                              net.Conn
	LastAcknowledgedReplicationOffset int
}

// Returns the ID for a replica server, generated based on its connection's remote address
func (replica *Replica) ID() string {
	return replica.Conn.RemoteAddr().String()
}
