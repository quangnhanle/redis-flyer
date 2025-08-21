package main

import (
	"flag"
	"log"
	"net"
	"os"

	"github.com/nhanlq/redis-go/app/commands"
	"github.com/nhanlq/redis-go/app/persistence"
	"github.com/nhanlq/redis-go/app/replication"
)

const NETWORK string = "tcp"
const ADDRESS string = "0.0.0.0"

func configureLogger() {
	log.SetFlags(0)
}

func parseCommandLineArguments() {
	portPtr := flag.String("port", "6379", "Port number on which to run Redis server")
	replicaOfPtr := flag.String("replicaof", "", "'<host> <port>' of the master server that this Redis server should replicate")
	rdbDirPtr := flag.String("dir", persistence.DEFAULT_RDB_DIR, "Directory in which to store RDB file")
	rdbFilenamePtr := flag.String("dbfilename", persistence.DEFAULT_RDB_FILENAME, "Filename for RDB file")

	flag.Parse()

	replication.UpdateServerConfig(*portPtr, *replicaOfPtr)
	persistence.RDB_DIR = *rdbDirPtr
	persistence.RDB_FILENAME = *rdbFilenamePtr
}

func runServer() {
	log.Printf("Running server on port %s...\n", replication.SERVER_CONFIG.Port)

	l, err := net.Listen(NETWORK, ADDRESS+":"+replication.SERVER_CONFIG.Port)
	if err != nil {
		log.Printf("Failed to bind to port %s: %s\n", replication.SERVER_CONFIG.Port, err.Error())
		os.Exit(1)
	}
	defer l.Close()

	for {
		conn, err := l.Accept()
		if err != nil {
			log.Println("Error accepting connection:", err.Error())
			continue
		}

		go commands.HandleClientConnection(conn)
	}
}

// Entrypoint into Redis Server program
func main() {
	configureLogger()
	parseCommandLineArguments()

	if replication.SERVER_CONFIG.IsReplica {
		// Handshake with the master, then process propagated commands in the background.
		connWithMaster, masterReader := replication.InitializeReplication()
		if connWithMaster != nil {
			go commands.HandleMasterConnection(connWithMaster, masterReader)
		}
	} else {
		replication.InitializeReplication()
		persistence.PersistFromRDB(persistence.RDBFilePath())
	}

	runServer()
}
