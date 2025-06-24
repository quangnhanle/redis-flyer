package store

import (
	"strconv"
	"strings"
	"time"
)

// Represents a Redis stream, an ordered collection of entries consisting of key-value pairs
type Stream struct {
	Entries []StreamEntry
}

// Represents an individual stream entry. Pairs is a flat list of alternating keys and values.
type StreamEntry struct {
	ID        string
	CreatedAt time.Time
	Pairs     []string
}

func (stream *Stream) addEntry(entryID string, pairs []string) {
	newEntry := StreamEntry{ID: entryID, CreatedAt: time.Now(), Pairs: pairs}
	stream.Entries = append(stream.Entries, newEntry)
}

func (stream *Stream) validEntryID(entryID string) (bool, string) {
	millisecondsTime, sequenceNumber, errorResponse, ok := splitEntryID(entryID)
	if !ok {
		return false, errorResponse
	}

	if millisecondsTime < 0 || sequenceNumber < 0 || (millisecondsTime == 0 && sequenceNumber == 0) {
		return false, "ERR The ID specified in XADD must be greater than 0-0"
	}

	if len(stream.Entries) > 0 {
		prevEntry := stream.Entries[len(stream.Entries)-1]
		prevMillisecondsTime, prevSequenceNumber, _, _ := splitEntryID(prevEntry.ID)

		if millisecondsTime < prevMillisecondsTime || (millisecondsTime == prevMillisecondsTime && sequenceNumber <= prevSequenceNumber) {
			return false, "ERR The ID specified in XADD is equal or smaller than the target stream top item"
		}
	}

	return true, ""
}

// Generates a full entry ID ("<ms>-<seq>") from the current time and the last entry.
func (stream *Stream) generateEntryID() string {
	currentTime := int(time.Now().UnixMilli())
	return strconv.Itoa(currentTime) + "-" + strconv.Itoa(stream.generateSequenceNumber(currentTime))
}

// Generates the sequence number for an entry ID at the given milliseconds time.
func (stream *Stream) generateSequenceNumber(millisecondsTime int) int {
	if len(stream.Entries) > 0 {
		prevEntry := stream.Entries[len(stream.Entries)-1]
		prevMillisecondsTime, prevSequenceNumber, _, _ := splitEntryID(prevEntry.ID)
		if millisecondsTime == prevMillisecondsTime {
			return prevSequenceNumber + 1
		}
	}

	if millisecondsTime == 0 {
		return 1
	}
	return 0
}

func (stream *Stream) getEntriesInRange(startMSTime int, startSeqNum int, endMSTime int, endSeqNum int, filterEntryNewerThanTime time.Time, exclusive bool) []StreamEntry {
	var entries []StreamEntry
	for _, entry := range stream.Entries {
		entryMillisecondsTime, entrySequenceNumber, _, _ := splitEntryID(entry.ID)
		if isEntryInRange(entryMillisecondsTime, entrySequenceNumber, startMSTime, startSeqNum, endMSTime, endSeqNum, exclusive) && entry.CreatedAt.After(filterEntryNewerThanTime) {
			entries = append(entries, entry)
		}
	}

	return entries
}

func isEntryInRange(entryMSTime int, entrySeqNum int, startMSTime int, startSeqNum int, endMSTime int, endSeqNum int, exclusive bool) bool {
	if entryMSTime < startMSTime || entryMSTime > endMSTime {
		return false
	}

	if entryMSTime == startMSTime && entrySeqNum < startSeqNum {
		return false
	}

	if entryMSTime == endMSTime && entrySeqNum > endSeqNum {
		return false
	}

	if exclusive && ((entryMSTime == startMSTime && entrySeqNum == startSeqNum) || (entryMSTime == endMSTime && entrySeqNum == endSeqNum)) {
		return false
	}

	return true
}

func splitEntryID(entryID string) (int, int, string, bool) {
	parts := strings.Split(entryID, "-")
	if len(parts) != 2 {
		return 0, 0, "ERR Invalid stream ID specified as stream command argument", false
	}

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

func addEntryToStream(stream *Stream, entryID string, pairs []string) (string, string, bool) {
	if entryID == "*" {
		entryID = stream.generateEntryID()
	} else if strings.HasSuffix(entryID, "-*") {
		msTimePart := entryID[:len(entryID)-2]
		millisecondsTime, err := strconv.Atoi(msTimePart)
		if err != nil {
			return "", "ERR Invalid stream ID specified as stream command argument", false
		}
		entryID = msTimePart + "-" + strconv.Itoa(stream.generateSequenceNumber(millisecondsTime))
	}

	valid, errorResponse := stream.validEntryID(entryID)
	if !valid {
		return "", errorResponse, false
	}

	stream.addEntry(entryID, pairs)
	return entryID, "", true
}
