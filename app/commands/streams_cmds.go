package commands

import (
	"math"
	"net"
	"strconv"
	"strings"
	"time"

	"github.com/nhanlq/redis-go/app/protocol"
	"github.com/nhanlq/redis-go/app/replication"
	"github.com/nhanlq/redis-go/app/store"
)

// XADD command
func xadd(conn net.Conn, command []string) {
	if len(command) < 5 || len(command)%2 != 1 {
		wrongNumberOfArguments(conn, "xadd")
		return
	}

	streamKey := command[1]
	entryID := command[2]
	pairs := command[3:]

	createdEntryID, errorResponse, ok := store.XAdd(streamKey, entryID, pairs)
	if !ok {
		write(conn, protocol.ToSimpleError(errorResponse))
		return
	}

	write(conn, protocol.ToBulkString(createdEntryID))

	// Propagate with the resolved ID so auto-generated IDs match on replicas.
	propagatedCommand := append([]string{"XADD", streamKey, createdEntryID}, pairs...)
	replication.PropagateRaw([]byte(protocol.ToArray(propagatedCommand)))
}

// XRANGE command
func xrange(conn net.Conn, command []string) {
	if len(command) != 4 {
		wrongNumberOfArguments(conn, "xrange")
		return
	}

	streamKey := command[1]
	startMSTime, startSeqNum, errorResponse, ok := getEntryIDParts(command[2], true)
	if !ok {
		write(conn, protocol.ToSimpleError(errorResponse))
		return
	}
	endMSTime, endSeqNum, errorResponse, ok := getEntryIDParts(command[3], false)
	if !ok {
		write(conn, protocol.ToSimpleError(errorResponse))
		return
	}

	entries, errorResponse, ok := store.XRange(streamKey, startMSTime, startSeqNum, endMSTime, endSeqNum)
	if !ok {
		write(conn, protocol.ToSimpleError(errorResponse))
		return
	}

	response := protocol.ArrayHeader(len(entries))
	for _, entry := range entries {
		response += encodeStreamEntry(entry)
	}
	write(conn, response)
}

// XREAD command
func xread(conn net.Conn, command []string) {
	streamsIndex, numPrefixParameters := 1, 2
	blockingTimeMS, filterEntryNewerThanTime := 0, time.Time{}

	if len(command) >= 2 && strings.ToLower(command[1]) == "block" {
		if len(command) < 6 {
			wrongNumberOfArguments(conn, "xread")
			return
		}

		blockForMS, err := strconv.Atoi(command[2])
		if err != nil || blockForMS < 0 {
			write(conn, protocol.ToSimpleError("ERR timeout is not an integer or out of range"))
			return
		}

		streamsIndex, numPrefixParameters = 3, 4
		blockingTimeMS = blockForMS
		filterEntryNewerThanTime = time.Now()
	}

	if len(command) < numPrefixParameters+2 || (len(command)-numPrefixParameters)%2 != 0 {
		wrongNumberOfArguments(conn, "xread")
		return
	}

	if strings.ToLower(command[streamsIndex]) != "streams" {
		write(conn, protocol.ToSimpleError("ERR only able to read from streams with 'xread' command"))
		return
	}

	time.Sleep(time.Duration(blockingTimeMS) * time.Millisecond)

	numStreams := (len(command) - numPrefixParameters) / 2
	response := protocol.ArrayHeader(numStreams)
	numTotalEntriesReturned := 0

	for i := range numStreams {
		streamKey := command[numPrefixParameters+i]
		startMSTime, startSeqNum, errorResponse, ok := getEntryIDParts(command[numPrefixParameters+i+numStreams], true)
		if !ok {
			write(conn, protocol.ToSimpleError(errorResponse))
			return
		}

		entries, errorResponse, ok := store.XRead(streamKey, startMSTime, startSeqNum, filterEntryNewerThanTime)
		if !ok {
			write(conn, protocol.ToSimpleError(errorResponse))
			return
		}
		numTotalEntriesReturned += len(entries)

		streamEncoded := protocol.ArrayHeader(2) + protocol.ToBulkString(streamKey) + protocol.ArrayHeader(len(entries))
		for _, entry := range entries {
			streamEncoded += encodeStreamEntry(entry)
		}
		response += streamEncoded
	}

	if numTotalEntriesReturned == 0 {
		write(conn, protocol.ToNullBulkString())
		return
	}

	write(conn, response)
}

// Encodes a stream entry as a RESP array of [entry ID, array of key-value pairs].
func encodeStreamEntry(entry store.StreamEntry) string {
	return protocol.ArrayHeader(2) + protocol.ToBulkString(entry.ID) + protocol.ToArray(entry.Pairs)
}

// Parses a stream entry ID into its milliseconds time and sequence number parts.
func getEntryIDParts(entryID string, isStart bool) (int, int, string, bool) {
	if isStart && (entryID == "-" || entryID == "$") {
		return 0, 0, "", true
	}

	if !isStart && entryID == "+" {
		return math.MaxInt, math.MaxInt, "", true
	}

	parts := strings.Split(entryID, "-")
	if len(parts) == 1 {
		millisecondsTime, err := strconv.Atoi(parts[0])
		if err != nil {
			return 0, 0, "ERR Invalid stream ID specified as stream command argument", false
		}
		if isStart {
			return millisecondsTime, 0, "", true
		}
		return millisecondsTime, math.MaxInt, "", true
	} else if len(parts) == 2 {
		millisecondsTime, err := strconv.Atoi(parts[0])
		if err != nil {
			return 0, 0, "ERR Invalid stream ID specified as stream command argument", false
		}
		sequenceNumber, err := strconv.Atoi(parts[1])
		if err != nil {
			return 0, 0, "ERR Invalid stream ID specified as stream command argument", false
		}
		return millisecondsTime, sequenceNumber, "", true
	}

	return 0, 0, "ERR Invalid stream ID specified as stream command argument", false
}
