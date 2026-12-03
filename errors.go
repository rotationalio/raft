package raft

import "errors"

var (
	// ErrParseHeader is returned when a binary header value cannot be parsed.
	ErrParseHeader = errors.New("could not parse header value")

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

	ErrEncodingVersion = errors.New("incorrect encoding version")
)
