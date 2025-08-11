package commands

import (
	"net"
	"sync"

	"github.com/nhanlq/redis-go/app/protocol"
	"github.com/nhanlq/redis-go/app/replication"
)

// Represents a Redis transaction, a group of commands executed together sequentially.
type Transaction struct {
	commands  [][]string
	responses []string
}

// Maps a client's connection ID to its open transaction, if any.
var activeTransactions = map[string]*Transaction{}
var activeTransactionsMu sync.Mutex

func getOpenTransaction(clientConn net.Conn) (*Transaction, bool) {
	activeTransactionsMu.Lock()
	defer activeTransactionsMu.Unlock()

	transaction, ok := activeTransactions[clientConn.RemoteAddr().String()]
	return transaction, ok
}

func deleteTransaction(clientConn net.Conn) {
	activeTransactionsMu.Lock()
	defer activeTransactionsMu.Unlock()

	delete(activeTransactions, clientConn.RemoteAddr().String())
}

func queueCommand(transaction *Transaction, command []string, conn net.Conn) {
	transaction.commands = append(transaction.commands, command)
	alwaysWrite(conn, protocol.ToSimpleString("QUEUED"))
}

func executeTransaction(transaction *Transaction, conn net.Conn) string {
	for _, command := range transaction.commands {
		executeCommand(command, true, conn)
		replication.PropagateCommand(command[0], []byte(protocol.ToArray(command)))
	}

	response := protocol.ArrayHeader(len(transaction.responses))
	for _, commandResponse := range transaction.responses {
		response += commandResponse
	}
	return response
}

// MULTI command
func multi(conn net.Conn) {
	_, open := getOpenTransaction(conn)
	if open {
		alwaysWrite(conn, protocol.ToSimpleError("ERR MULTI calls can not be nested"))
		return
	}

	transaction := Transaction{commands: [][]string{}, responses: []string{}}

	activeTransactionsMu.Lock()
	activeTransactions[conn.RemoteAddr().String()] = &transaction
	activeTransactionsMu.Unlock()

	alwaysWrite(conn, protocol.ToSimpleString("OK"))
}

// EXEC command
func exec(conn net.Conn) {
	transaction, open := getOpenTransaction(conn)
	if !open {
		alwaysWrite(conn, protocol.ToSimpleError("ERR EXEC without MULTI"))
		return
	}

	response := executeTransaction(transaction, conn)
	deleteTransaction(conn)
	alwaysWrite(conn, response)
}

// DISCARD command
func discard(conn net.Conn) {
	_, open := getOpenTransaction(conn)
	if !open {
		alwaysWrite(conn, protocol.ToSimpleError("ERR DISCARD without MULTI"))
		return
	}

	deleteTransaction(conn)
	alwaysWrite(conn, protocol.ToSimpleString("OK"))
}
