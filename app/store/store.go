package store

import (
	"sync"
	"time"
)

// Represents a store of key-value pairs. The unexported methods assume the caller holds
// the lock.
type KeyValueStore struct {
	mu   sync.Mutex
	data map[string]KeyValue
}

// Gets the value for the given key, if it exists and is not expired.
func (kvs *KeyValueStore) getUnlocked(key string) (KeyValue, bool) {
	kv, ok := kvs.data[key]
	if !ok {
		return kv, false
	}

	if kv.IsExpired() {
		delete(kvs.data, key)
		return kv, false
	}

	return kv, true
}

// Sets the string value associated with the given key in the store, with some expiration.
func (kvs *KeyValueStore) setStringUnlocked(key string, value string, expiration time.Time) {
	kvs.data[key] = KeyValue{Value: value, Type: "string", Expiration: expiration}
}

// Deletes the given key, returning whether it existed.
func (kvs *KeyValueStore) deleteKeyUnlocked(key string) bool {
	_, ok := kvs.data[key]
	delete(kvs.data, key)
	return ok
}
