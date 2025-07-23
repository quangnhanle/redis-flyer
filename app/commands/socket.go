package commands

import (
	"bufio"
	"io"
	"log"
	"net"

	"github.com/nhanlq/redis-go/app/protocol"
	"github.com/nhanlq/redis-go/app/pubsub"
	"github.com/nhanlq/redis-go/app/replication"
)

// Handles the connection as a client, looping over received commands and executing them.
func HandleClientConnection(conn net.Conn) {
	defer conn.Close()
	defer cleanUpConnection(conn)

	log.Println("Handling connection from", conn.RemoteAddr())
	handleConnection(conn, bufio.NewReader(conn))
}

// Handles a replica's connection to its master, processing propagated commands. The reader
// is the one from the handshake, as it may already hold buffered data.
func HandleMasterConnection(conn net.Conn, reader *bufio.Reader) {
	defer conn.Close()

	log.Println("Handling connection with master at", conn.RemoteAddr())
	handleConnection(conn, reader)
	log.Println("Connection with master closed")
}

func handleConnection(conn net.Conn, reader *bufio.Reader) {
	for {
		command, commandBytes, err := protocol.ReadCommand(reader)
		if err != nil {
			if err != io.EOF {
				log.Println("Error reading command from connection:", err.Error())
			}
			return
		}
		if len(command) == 0 {
			continue
		}

		executeCommand(command, false, conn)
		replication.PropagateCommand(command[0], commandBytes)
		replication.UpdateReplicationOffsetOnReplica(conn, len(commandBytes))
	}
}

func cleanUpConnection(conn net.Conn) {
	deleteTransaction(conn)
	pubsub.UnsubscribeAll(conn)
	replication.RemoveReplica(conn)
}

// Writes the message to the connection, unless it should be captured by an open
// transaction or suppressed because it responds to a command propagated by the master.
func write(conn net.Conn, message string) {
	transaction, open := getOpenTransaction(conn)
	if open {
		transaction.responses = append(transaction.responses, message)
		return
	}

	if replication.IsMasterConnection(conn) {
		return
	}

	alwaysWrite(conn, message)
}

func alwaysWrite(conn net.Conn, message string) {
	_, err := conn.Write([]byte(message))
	if err != nil {
		log.Println("Error writing to connection:", err.Error())
		conn.Close()
	}
}
