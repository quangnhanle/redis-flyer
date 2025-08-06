package commands

import (
	"net"

	"github.com/nhanlq/redis-go/app/protocol"
	"github.com/nhanlq/redis-go/app/pubsub"
)

// SUBSCRIBE command
func subscribe(conn net.Conn, command []string) {
	if len(command) < 2 {
		wrongNumberOfArguments(conn, "subscribe")
		return
	}

	for _, channel := range command[1:] {
		numSubscriptions := pubsub.Subscribe(conn, channel)
		write(conn, protocol.ToMixedArray([]interface{}{"subscribe", channel, numSubscriptions}))
	}
}

// UNSUBSCRIBE command
func unsubscribe(conn net.Conn, command []string) {
	channels := command[1:]
	if len(channels) == 0 {
		channels = pubsub.GetSubscribedChannels(conn)
	}

	if len(channels) == 0 {
		write(conn, protocol.ArrayHeader(3)+protocol.ToBulkString("unsubscribe")+protocol.ToNullBulkString()+protocol.ToInteger(0))
		return
	}

	for _, channel := range channels {
		numSubscriptions := pubsub.Unsubscribe(conn, channel)
		write(conn, protocol.ToMixedArray([]interface{}{"unsubscribe", channel, numSubscriptions}))
	}
}

// PUBLISH command
func publish(conn net.Conn, command []string) {
	if len(command) != 3 {
		wrongNumberOfArguments(conn, "publish")
		return
	}

	numClientsReceived := pubsub.Publish(command[1], command[2])
	write(conn, protocol.ToInteger(numClientsReceived))
}
