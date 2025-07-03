package pubsub

import (
	"log"
	"net"
	"sync"

	"github.com/nhanlq/redis-go/app/protocol"
)

// Represents a manager of Redis pubsub functionality, mapping clients to channels and back.
type PubSubManager struct {
	mu             sync.RWMutex
	clientChannels map[net.Conn]map[string]struct{} // client -> set of channels
	channelClients map[string]map[net.Conn]struct{} // channel -> set of clients
}

// Maps between clients and channels for pubsub
var PUBSUB_MANAGER = PubSubManager{
	clientChannels: make(map[net.Conn]map[string]struct{}),
	channelClients: make(map[string]map[net.Conn]struct{}),
}

// Stores the commands that are allowed while a client is in subscribed mode
var SUBSCRIBED_MODE_ALLOWED_COMMANDS = map[string]struct{}{
	"subscribe":   {},
	"unsubscribe": {},
	"ping":        {},
	"quit":        {},
}

// Determines whether the given client is in subscribed mode (subscribed to at least one channel)
func InSubscribedMode(conn net.Conn) bool {
	PUBSUB_MANAGER.mu.RLock()
	defer PUBSUB_MANAGER.mu.RUnlock()

	_, ok := PUBSUB_MANAGER.clientChannels[conn]
	return ok
}

// Subscribes the client to the channel, returning its resulting subscription count.
func Subscribe(conn net.Conn, channel string) int {
	PUBSUB_MANAGER.mu.Lock()
	defer PUBSUB_MANAGER.mu.Unlock()

	if _, ok := PUBSUB_MANAGER.clientChannels[conn]; !ok {
		PUBSUB_MANAGER.clientChannels[conn] = make(map[string]struct{})
	}

	if !isSubscribed(conn, channel) {
		PUBSUB_MANAGER.clientChannels[conn][channel] = struct{}{}
		if _, ok := PUBSUB_MANAGER.channelClients[channel]; !ok {
			PUBSUB_MANAGER.channelClients[channel] = make(map[net.Conn]struct{})
		}
		PUBSUB_MANAGER.channelClients[channel][conn] = struct{}{}
	}

	return len(PUBSUB_MANAGER.clientChannels[conn])
}

// Unsubscribes the client from the channel, returning its resulting subscription count.
func Unsubscribe(conn net.Conn, channel string) int {
	PUBSUB_MANAGER.mu.Lock()
	defer PUBSUB_MANAGER.mu.Unlock()

	return unsubscribeLocked(conn, channel)
}

// Unsubscribes the client from all its channels, returning them.
func UnsubscribeAll(conn net.Conn) []string {
	PUBSUB_MANAGER.mu.Lock()
	defer PUBSUB_MANAGER.mu.Unlock()

	channels := subscribedChannelsLocked(conn)
	for _, channel := range channels {
		unsubscribeLocked(conn, channel)
	}
	return channels
}

// Publishes the message to the channel, returning the number of clients it was sent to.
func Publish(channel string, message string) int {
	PUBSUB_MANAGER.mu.RLock()
	defer PUBSUB_MANAGER.mu.RUnlock()

	channelClients, ok := PUBSUB_MANAGER.channelClients[channel]
	if !ok {
		return 0
	}

	data := protocol.ToArray([]string{"message", channel, message})
	for channelClient := range channelClients {
		_, err := channelClient.Write([]byte(data))
		if err != nil {
			log.Println("Error writing to subscribed client:", err.Error())
		}
	}

	return len(channelClients)
}

// Returns all channels that the given client is currently subscribed to
func GetSubscribedChannels(conn net.Conn) []string {
	PUBSUB_MANAGER.mu.RLock()
	defer PUBSUB_MANAGER.mu.RUnlock()

	return subscribedChannelsLocked(conn)
}

func subscribedChannelsLocked(conn net.Conn) []string {
	clientChannels, ok := PUBSUB_MANAGER.clientChannels[conn]
	if !ok {
		return []string{}
	}

	subbedChannels := make([]string, 0, len(clientChannels))
	for clientChannel := range clientChannels {
		subbedChannels = append(subbedChannels, clientChannel)
	}

	return subbedChannels
}

func unsubscribeLocked(conn net.Conn, channel string) int {
	if isSubscribed(conn, channel) {
		delete(PUBSUB_MANAGER.clientChannels[conn], channel)
		if len(PUBSUB_MANAGER.clientChannels[conn]) == 0 {
			delete(PUBSUB_MANAGER.clientChannels, conn)
		}

		delete(PUBSUB_MANAGER.channelClients[channel], conn)
		if len(PUBSUB_MANAGER.channelClients[channel]) == 0 {
			delete(PUBSUB_MANAGER.channelClients, channel)
		}
	}

	return len(PUBSUB_MANAGER.clientChannels[conn])
}

func isSubscribed(conn net.Conn, channel string) bool {
	_, ok := PUBSUB_MANAGER.clientChannels[conn][channel]
	return ok
}
