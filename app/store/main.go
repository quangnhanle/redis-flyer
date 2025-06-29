package store

import (
	"math"
	"path"
	"strconv"
	"time"
)

// NOTE: only passive expiration is supported (expired keys are deleted on access).

const WRONGTYPE_ERROR = "WRONGTYPE Operation against a key holding the wrong kind of value"

// Maps string keys to the values they are associated with in the Redis store
var REDIS_STORE = &KeyValueStore{data: make(map[string]KeyValue)}

// Returns all non-expired keys in the store matching the given glob-style pattern
func Keys(pattern string) []string {
	REDIS_STORE.mu.Lock()
	defer REDIS_STORE.mu.Unlock()

	keys := []string{}
	for key, kv := range REDIS_STORE.data {
		if kv.IsExpired() {
			delete(REDIS_STORE.data, key)
			continue
		}
		if matchesPattern(pattern, key) {
			keys = append(keys, key)
		}
	}
	return keys
}

// Returns a snapshot of all non-expired string key-value pairs, for use by RDB persistence.
func SnapshotStrings() map[string]KeyValue {
	REDIS_STORE.mu.Lock()
	defer REDIS_STORE.mu.Unlock()

	snapshot := make(map[string]KeyValue)
	for key, kv := range REDIS_STORE.data {
		if kv.Type != "string" {
			continue
		}
		if kv.IsExpired() {
			delete(REDIS_STORE.data, key)
			continue
		}
		snapshot[key] = kv
	}
	return snapshot
}

// Returns the type for the given key, if that key exists
func Type(key string) (string, bool) {
	REDIS_STORE.mu.Lock()
	defer REDIS_STORE.mu.Unlock()

	kv, ok := REDIS_STORE.getUnlocked(key)
	if !ok {
		return "", false
	}

	return kv.Type, true
}

// Gets the string value associated with the given key, if that key exists
func Get(key string) (string, bool, string) {
	REDIS_STORE.mu.Lock()
	defer REDIS_STORE.mu.Unlock()

	kv, ok := REDIS_STORE.getUnlocked(key)
	if !ok {
		return "", false, ""
	}
	if kv.Type != "string" {
		return "", false, WRONGTYPE_ERROR
	}

	return kv.Value.(string), true, ""
}

// Sets the string value associated with the given key, with some expiration
func Set(key string, value string, expiration time.Time) {
	REDIS_STORE.mu.Lock()
	defer REDIS_STORE.mu.Unlock()

	REDIS_STORE.setStringUnlocked(key, value, expiration)
}

// Deletes the key-value pair associated with the given key
func DeleteKey(key string) bool {
	REDIS_STORE.mu.Lock()
	defer REDIS_STORE.mu.Unlock()

	return REDIS_STORE.deleteKeyUnlocked(key)
}

// Increments the integer value for the given key, preserving its expiration.
func Incr(key string) (int, string, bool) {
	REDIS_STORE.mu.Lock()
	defer REDIS_STORE.mu.Unlock()

	kv, ok := REDIS_STORE.getUnlocked(key)
	if ok && kv.Type != "string" {
		return 0, WRONGTYPE_ERROR, false
	}

	stringInt, expiration := "0", time.Time{}
	if ok {
		stringInt = kv.Value.(string)
		expiration = kv.Expiration
	}

	num, err := strconv.Atoi(stringInt)
	if err != nil {
		return 0, "ERR value is not an integer or out of range", false
	}

	REDIS_STORE.setStringUnlocked(key, strconv.Itoa(num+1), expiration)
	return num + 1, "", true
}

// Creates an entry in the given stream, creating the stream if it does not exist.
func XAdd(streamKey string, entryID string, pairs []string) (string, string, bool) {
	REDIS_STORE.mu.Lock()
	defer REDIS_STORE.mu.Unlock()

	kv, ok := REDIS_STORE.getUnlocked(streamKey)
	if ok && kv.Type != "stream" {
		return "", WRONGTYPE_ERROR, false
	}

	var stream *Stream
	if ok {
		stream = kv.Value.(*Stream)
	} else {
		stream = &Stream{Entries: []StreamEntry{}}
	}

	createdEntryID, errorResponse, added := addEntryToStream(stream, entryID, pairs)
	if !added {
		return "", errorResponse, false
	}

	if !ok {
		REDIS_STORE.data[streamKey] = KeyValue{Value: stream, Type: "stream"}
	}
	return createdEntryID, "", true
}

// Retrieves a range of entries in the given stream
func XRange(streamKey string, startMSTime int, startSeqNum int, endMSTime int, endSeqNum int) ([]StreamEntry, string, bool) {
	REDIS_STORE.mu.Lock()
	defer REDIS_STORE.mu.Unlock()

	kv, ok := REDIS_STORE.getUnlocked(streamKey)
	if !ok {
		return []StreamEntry{}, "", true
	}
	if kv.Type != "stream" {
		return nil, WRONGTYPE_ERROR, false
	}

	stream := kv.Value.(*Stream)
	return stream.getEntriesInRange(startMSTime, startSeqNum, endMSTime, endSeqNum, time.Time{}, false), "", true
}

// Reads entries after the given start index (exclusive) in the given stream.
func XRead(streamKey string, startMSTime int, startSeqNum int, filterEntryNewerThanTime time.Time) ([]StreamEntry, string, bool) {
	REDIS_STORE.mu.Lock()
	defer REDIS_STORE.mu.Unlock()

	kv, ok := REDIS_STORE.getUnlocked(streamKey)
	if !ok {
		return []StreamEntry{}, "", true
	}
	if kv.Type != "stream" {
		return nil, WRONGTYPE_ERROR, false
	}

	stream := kv.Value.(*Stream)
	return stream.getEntriesInRange(startMSTime, startSeqNum, math.MaxInt, math.MaxInt, filterEntryNewerThanTime, true), "", true
}

// Appends the given elements to the end of the list associated with the given key,
// creating that list if it does not exist
func RPush(listKey string, elements []string) (int, string, bool) {
	REDIS_STORE.mu.Lock()
	defer REDIS_STORE.mu.Unlock()

	list, errorResponse, ok := getOrCreateListUnlocked(listKey)
	if !ok {
		return 0, errorResponse, false
	}

	newListLength := list.appendElements(elements)
	notifyBlpopWaiterUnlocked(listKey)
	return newListLength, "", true
}

// Inserts the given elements at the front of the list associated with the given key,
// creating that list if it does not exist
func LPush(listKey string, elements []string) (int, string, bool) {
	REDIS_STORE.mu.Lock()
	defer REDIS_STORE.mu.Unlock()

	list, errorResponse, ok := getOrCreateListUnlocked(listKey)
	if !ok {
		return 0, errorResponse, false
	}

	newListLength := list.prependElements(reverseSlice(elements))
	notifyBlpopWaiterUnlocked(listKey)
	return newListLength, "", true
}

// Returns the elements in the given list within the specified range.
func LRange(listKey string, startIndex int, stopIndex int) ([]string, string, bool) {
	REDIS_STORE.mu.Lock()
	defer REDIS_STORE.mu.Unlock()

	kv, ok := REDIS_STORE.getUnlocked(listKey)
	if !ok {
		return []string{}, "", true
	}
	if kv.Type != "list" {
		return nil, WRONGTYPE_ERROR, false
	}

	list := kv.Value.(*List)
	return list.getElementsInRange(startIndex, stopIndex), "", true
}

// Returns the length of the list associated with the given key, considering that list
// as empty if the key does not exist
func LLen(listKey string) (int, string, bool) {
	REDIS_STORE.mu.Lock()
	defer REDIS_STORE.mu.Unlock()

	kv, ok := REDIS_STORE.getUnlocked(listKey)
	if !ok {
		return 0, "", true
	}
	if kv.Type != "list" {
		return 0, WRONGTYPE_ERROR, false
	}

	list := kv.Value.(*List)
	return len(list.Entries), "", true
}

// Removes and returns the first elements from the list associated with the given key,
// considering that list as empty if the key does not exist
func LPop(listKey string, popCount int) ([]string, string, bool) {
	REDIS_STORE.mu.Lock()
	defer REDIS_STORE.mu.Unlock()

	return lPopUnlocked(listKey, popCount)
}

func lPopUnlocked(listKey string, popCount int) ([]string, string, bool) {
	kv, ok := REDIS_STORE.getUnlocked(listKey)
	if !ok {
		return []string{}, "", true
	}
	if kv.Type != "list" {
		return nil, WRONGTYPE_ERROR, false
	}

	list := kv.Value.(*List)
	poppedElements := list.popLeftElements(popCount)
	if len(list.Entries) == 0 {
		REDIS_STORE.deleteKeyUnlocked(listKey)
	}
	return poppedElements, "", true
}

// Removes and returns the first element from the first non-empty list among the given keys,
// blocking up to the timeout (zero blocks indefinitely). noWait skips the blocking phase.
func BLPop(listKeys []string, timeout time.Duration, noWait bool) (string, string, bool, string, bool) {
	var deadline time.Time
	if timeout > 0 {
		deadline = time.Now().Add(timeout)
	}

	for {
		REDIS_STORE.mu.Lock()

		for _, listKey := range listKeys {
			kv, ok := REDIS_STORE.getUnlocked(listKey)
			if !ok {
				continue
			}
			if kv.Type != "list" {
				REDIS_STORE.mu.Unlock()
				return "", "", false, WRONGTYPE_ERROR, false
			}

			list := kv.Value.(*List)
			if len(list.Entries) > 0 {
				poppedElements := list.popLeftElements(1)
				if len(list.Entries) == 0 {
					REDIS_STORE.deleteKeyUnlocked(listKey)
				}
				REDIS_STORE.mu.Unlock()
				return poppedElements[0], listKey, true, "", true
			}
		}

		if noWait {
			REDIS_STORE.mu.Unlock()
			return "", "", false, "", true
		}

		// Register a waiter under the lock (so no push is missed), then wait unlocked.
		waitChan := make(chan string, 1)
		registerBlpopWaiterUnlocked(listKeys, waitChan)
		REDIS_STORE.mu.Unlock()

		var timer *time.Timer
		var timeoutChan <-chan time.Time
		if !deadline.IsZero() {
			remaining := time.Until(deadline)
			if remaining <= 0 {
				cleanUpBlpopWaiter(listKeys, waitChan)
				return "", "", false, "", true
			}
			timer = time.NewTimer(remaining)
			timeoutChan = timer.C
		}

		select {
		case <-waitChan:
			if timer != nil {
				timer.Stop()
			}
			cleanUpBlpopWaiter(listKeys, waitChan)
		case <-timeoutChan:
			cleanUpBlpopWaiter(listKeys, waitChan)
			return "", "", false, "", true
		}
	}
}

// Adds the given members with their scores to the sorted set, creating it if needed.
// Returns the number of newly-added members.
func ZAdd(setKey string, memberScores []MemberScore) (int, string, bool) {
	REDIS_STORE.mu.Lock()
	defer REDIS_STORE.mu.Unlock()

	kv, ok := REDIS_STORE.getUnlocked(setKey)
	if ok && kv.Type != "zset" {
		return 0, WRONGTYPE_ERROR, false
	}

	var sortedSet *SortedSet
	if ok {
		sortedSet = kv.Value.(*SortedSet)
	} else {
		sortedSet = createEmptySortedSetUnlocked(setKey, REDIS_STORE)
	}

	numNewMembers := sortedSet.addMembers(memberScores)
	return numNewMembers, "", true
}

// Returns the rank and score of the member in the sorted set associated with the given key
func ZRank(setKey string, member string) (int, float64, bool, string, bool) {
	REDIS_STORE.mu.Lock()
	defer REDIS_STORE.mu.Unlock()

	kv, ok := REDIS_STORE.getUnlocked(setKey)
	if !ok {
		return 0, 0, false, "", true
	}
	if kv.Type != "zset" {
		return 0, 0, false, WRONGTYPE_ERROR, false
	}

	sortedSet := kv.Value.(*SortedSet)
	rank, score, memberExists := sortedSet.getRankAndScore(member)
	return rank, score, memberExists, "", true
}

// Returns the sorted elements in the range [startIndex, stopIndex] of the sorted set.
func ZRange(setKey string, startIndex int, stopIndex int) ([]string, string, bool) {
	REDIS_STORE.mu.Lock()
	defer REDIS_STORE.mu.Unlock()

	kv, ok := REDIS_STORE.getUnlocked(setKey)
	if !ok {
		return []string{}, "", true
	}
	if kv.Type != "zset" {
		return nil, WRONGTYPE_ERROR, false
	}

	sortedSet := kv.Value.(*SortedSet)
	size := sortedSet.SkipList.size
	startIndex, stopIndex = convertRangeIndexes(startIndex, stopIndex, size)
	return sortedSet.SkipList.GetElementsInRange(startIndex, stopIndex), "", true
}

// Returns the cardinality (number of elements) of the sorted set associated with the given key
func ZCard(setKey string) (int, string, bool) {
	REDIS_STORE.mu.Lock()
	defer REDIS_STORE.mu.Unlock()

	kv, ok := REDIS_STORE.getUnlocked(setKey)
	if !ok {
		return 0, "", true
	}
	if kv.Type != "zset" {
		return 0, WRONGTYPE_ERROR, false
	}

	sortedSet := kv.Value.(*SortedSet)
	return sortedSet.SkipList.size, "", true
}

// Returns the score of the member in the sorted set associated with the given key
func ZScore(setKey string, member string) (float64, bool, string, bool) {
	REDIS_STORE.mu.Lock()
	defer REDIS_STORE.mu.Unlock()

	kv, ok := REDIS_STORE.getUnlocked(setKey)
	if !ok {
		return 0, false, "", true
	}
	if kv.Type != "zset" {
		return 0, false, WRONGTYPE_ERROR, false
	}

	sortedSet := kv.Value.(*SortedSet)
	score, memberExists := sortedSet.Scores[member]
	return score, memberExists, "", true
}

// Removes the specified members from the sorted set associated with the given key,
// returning the number of members removed
func ZRem(setKey string, members []string) (int, string, bool) {
	REDIS_STORE.mu.Lock()
	defer REDIS_STORE.mu.Unlock()

	kv, ok := REDIS_STORE.getUnlocked(setKey)
	if !ok {
		return 0, "", true
	}
	if kv.Type != "zset" {
		return 0, WRONGTYPE_ERROR, false
	}

	sortedSet := kv.Value.(*SortedSet)
	return sortedSet.removeMembers(members), "", true
}

func getOrCreateListUnlocked(listKey string) (*List, string, bool) {
	kv, ok := REDIS_STORE.getUnlocked(listKey)
	if ok && kv.Type != "list" {
		return nil, WRONGTYPE_ERROR, false
	}

	if ok {
		return kv.Value.(*List), "", true
	}
	return createEmptyListUnlocked(listKey, REDIS_STORE), "", true
}

// Converts possibly-negative range indexes into absolute indexes for the given length.
func convertRangeIndexes(startIndex int, stopIndex int, length int) (int, int) {
	if startIndex < 0 {
		startIndex = length + startIndex
		if startIndex < 0 {
			startIndex = 0
		}
	}
	if stopIndex < 0 {
		stopIndex = length + stopIndex
	}
	return startIndex, stopIndex
}

func matchesPattern(pattern string, key string) bool {
	if pattern == "*" {
		return true
	}
	matched, err := path.Match(pattern, key)
	if err != nil {
		return pattern == key
	}
	return matched
}
