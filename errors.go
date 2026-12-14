package raft

import "errors"

var (
	// ErrStopped is returned by the raft node when the message processing loop is
	// stopped and indicates to the application that it should stop sending messages
	// to the node.
	ErrStopped = errors.New("raft is stopped")

	// ErrUnknownEntryType is returned when an unknown entry type is encountered.
	ErrUnknownEntryType = errors.New("unknown entry type")

	// ErrCompacted is returned by Storage.Entries/Compact when a requested index
	// is unavailable because it is earlier than the last snapshot index.
	ErrCompacted = errors.New("index unavailable due to compaction")

	// ErrSnapshotIndex is returned when creating a snapshot with an index that comes
	// before the existing snapshot index.
	ErrSnapshotIndex = errors.New("index comes before existing snapshot index")

	// ErrIndexUnavailable is returned by Storage storage interface when requested
	// log entries are not able to be retrieved for a non fatal reason.
	ErrIndexUnavailable = errors.New("entry at index is unavailable")

	// ErrSnapshotNotReady is returned by Storage storage when the
	// required snapshot is temporarily unavailable so that the snapshot retrieval can
	// be retried after a delay.
	ErrSnapshotNotReady = errors.New("snapshot is temporarily unavailable")

	// All serialized data structures are versioned to allow for change management; this
	// error is returned when the encoding version is incorrect and the library cannot
	// process the data.
	ErrEncodingVersion = errors.New("incorrect encoding version")
)

// Configuration errors
var (
	ErrIDRequired           = errors.New("non-zero ID is required")
	ErrDispatcherRequired   = errors.New("Dispatcher is required")
	ErrStorageRequired      = errors.New("Storage is required")
	ErrStateMachineRequired = errors.New("StateMachine is required")
)
