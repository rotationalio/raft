package raft

import (
	"context"
	"sync"

	"go.rtnl.ai/raft/lani"
)

type Raft interface {
	Receiver
	Proposer

	// Start the raft instance and begin the event loop. This will cause the Raft node
	// to register itself with the dispatcher and add callbacks to the ticker to begin
	// processing messages. If the Raft node cannot start, an error will be returned.
	Start(ctx context.Context) error

	// Shutdown the raft instance and clean up any resources. After Shutdown is called,
	// the Raft node will be in a state where it can be started again if necessary.
	// Once shutdown is called, the Raft node will no longer process messages.
	Shutdown(ctx context.Context) error

	// Reboot and recover the raft instance by shutting down the instance and starting
	// it again with the same configuration but resetting its state, dispatcher, and
	// ticker interfaces. This is useful for recovering from a crash or other unexpected
	// failure without having to restart the entire application.
	Reboot(ctx context.Context) error
}

//============================================================================
// Raft Implementation
//============================================================================

func New(config Config) (Raft, error) {
	node := &Node{}
	if err := node.Configure(config); err != nil {
		return nil, err
	}
	return node, nil
}

// Node is the implementation of the Raft interface that implements the Raft protocol
// using an event driven one-big pipe pattern. All events are serialized through a
// single buffered channel and handled one at a time to provide concurrency safety.
type Node struct {
	sync.RWMutex
	// config       Config
	// msgs         chan *Message
	// shutdown     chan struct{}
	// dispatcher   Dispatcher
	// heartbeat    Ticker
	// election     Ticker
	// storage      Storage
	// stateMachine StateMachine
}

func (n *Node) Configure(config Config) error {
	return nil
}

func (n *Node) Start(ctx context.Context) error {
	return nil
}

func (n *Node) Shutdown(ctx context.Context) error {
	return nil
}

func (n *Node) Reboot(ctx context.Context) error {
	return nil
}

func (n *Node) Recv(ctx context.Context, message *Message) error {
	return nil
}

func (n *Node) Propose(ctx context.Context, entry []byte) error {
	return nil
}

//============================================================================
// Data Serialization Version
//============================================================================

const version uint8 = 1

func checkVersion(decoder *lani.Decoder) (err error) {
	var v uint8
	if v, err = decoder.DecodeUint8(); err != nil {
		return err
	}
	if v != version {
		return ErrEncodingVersion
	}
	return nil
}
