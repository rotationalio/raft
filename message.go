package raft

import (
	"fmt"
	"log/slog"

	"go.rtnl.ai/raft/pid"
)

// The message type is a single byte that identifies the type of message and therefore
// the data that is expected to be present in the message.
type MessageType uint8

const (
	MsgUnknown MessageType = iota
	MsgElectionTimeout
	MsgHeartbeatTimeout
	MsgPropose
	MsgVoteRequest
	MsgVoteReply
	MsgAppendRequest
	MsgAppendReply
	MsgUnreachable
	MsgSnapshotRequest
	MsgSnapshotReply
	msgTypeTerminator
)

// Messages are the fundamental unit of communication between raft peers and replicas,
// as well as inter-process communication between go routines such as the tickers.
// Messages represent events that cause the raft node to perform consensus actions and
// change its internal state as a result.
//
// Messages are typed so that only a single struct is needed to represent all messages.
// This allows for messages to be serialized and sent on a single channel or network
// connection. The encoding and decoding of the messages is determined by the type to
// ensure that no extraneous data to the type is sent or received. If the message type
// does not have the correct or required data, an error will be returned.
//
// NOTE: this means that when adding new message types, the encode, decode, and
// validation logic must also be added to the message type.
type Message struct {
	Type        MessageType
	To          pid.PID
	From        pid.PID
	Term        uint64
	LogTerm     uint64
	Latest      uint64
	LastApplied uint64
	Commit      uint64
	Reject      bool
	Vote        pid.PID
	Entries     []*Entry
	Snapshot    *Snapshot
}

func (m Message) String() string {
	return fmt.Sprintf("%s{From: %s, To: %s}", m.Type.String(), m.From.String(), m.To.String())
}

func (m Message) LogValue() slog.Value {
	// TODO: return other fields based on the message type.
	return slog.GroupValue(
		slog.String("type", m.Type.String()),
		slog.String("from", m.From.String()),
		slog.String("to", m.To.String()),
	)
}

// A message is zero if it has no type, from, or to.
func (m Message) IsZero() bool {
	// TODO: determine zero-valuedness based on the message type.
	return m.Type == MsgUnknown && m.From.IsZero() && m.To.IsZero()
}

// The number of bytes that every message is encoded in before its varints and its
// data: a byte for the version and a byte for the type, then 32 bytes for the PIDs.
const messageBaseSize = 34

func (m Message) Size() int {
	// These message types will never be encoded since they are inter-process.
	if m.Type <= MsgHeartbeatTimeout {
		return 0
	}

	// TODO: return the exact number of bytes based on the message type.
	return messageBaseSize
}

//============================================================================
// Message Type Strings
//============================================================================

var messageTypeStrings = [11]string{
	"Unknown", "ElectionTimeout", "HeartbeatTimeout", "Propose",
	"VoteRequest", "VoteReply", "AppendRequest", "AppendReply",
	"Unreachable", "SnapshotRequest", "SnapshotReply",
}

func (m MessageType) String() string {
	if m >= msgTypeTerminator {
		return messageTypeStrings[0]
	}
	return messageTypeStrings[m]
}
