package raft

// Storage is an interface that may be implemented by the application to retrieve
// distributed log entries, snapshots, and state from a persistent store.
//
// If any Storage method returns an error, the raft instance will become inoperable and
// the application should cleanup and recover/restart in this case.
type Storage interface {
	// Returns the last persisted state information, which may be nil to indicate that
	// no hard state has been persisted yet.
	HardState() (*HardState, error)

	// Returns the last committed quorum configuration information and is used at
	// startup to allow the node to catch up with any online quorum changes. The
	// returned state must not be nil; if no quorum information has been saved, then
	// an empty Quorum should be returned instead.
	Quorum() (*Quorum, error)

	// Persists the current state of the raft node to storage. If either the hard state
	// or the quorum configuration is nil, then it should be treated as no change from
	// what was previously persisted.
	Persist(hardState *HardState, quorum *Quorum) error

	// Appends the new entries to storage. Appends should be durable (e.g. flushed to
	// disk) if no error is returned.
	Append(entries []*Entry) error

	// Entries returns a slice of consecutive log entries in the range
	// [startIndex, endIndex), starting with and including the startIndex entry. The
	// maxSize limits the total size of the log entries returned, but at least one
	// entry must be returned even if it exceeds the maxSize.
	//
	// The caller of Entries owns the returned slice and may append to it, though the
	// individual entries in the slice must not be mutated. As a result, the Storage
	// implementation must allocate the slice before returning it.
	//
	// Should return ErrCompacted if startIndex is earlier than the last snapshot index.
	// Should return ErrIndexUnavailable if an entry is not able to be retrieved.
	Entries(startIndex, endIndex, maxSize uint64) ([]*Entry, error)

	// Term returns the term of entry at index i, which must be in the range of
	// [FirstIndex()-1, LastIndex()]. The term of the entry before the first index must
	// be stored for algorithmic purposes even though the rest of the entry may not be
	// available.
	Term(index uint64) (uint64, error)

	// FirstIndex returns the index of the first entry in the log that can be retrieved
	// using Entries (older entries may have been compacted into the latest snapshot).
	FirstIndex() (uint64, error)

	// Returns the index of the last entry in the log.
	LastIndex() (uint64, error)

	// Snapshot returns the most recent snapshot. If snapshot is temporarily
	// unavailable, it should return ErrSnapshotNotReady, so that the application can
	// retry after a delay.
	Snapshot() (*Snapshot, error)

	// Save overwrites the contents of the storage object with the provided
	// snapshot; this is the snapshot that should be used to bring the node up to date.
	Save(snapshot *Snapshot) error

	// Compact discards all log entries prior to compactIndex. The caller must ensure
	// that it does not compact an index greater than the last applied index.
	Compact(compactIndex uint64) error
}

// StateMachine is an interface that must be implemented by the application to apply
// log entries that are committed by the Raft node and to provide a snapshot of the
// current state of the application. For example consider an application that maintains
// a key-value store. Entries in the distributed log hold commands such as Put, Get, or
// Set and committed entries are applied to the state machine to update the key-value
// store. The state machine CreateSnapshot command would return the current value for
// all keys in the the store at the specified index so that the snapshot can be used
// to bring other nodes up to date without having to replay the entire log of entries.
type StateMachine interface {
	// Apply the committed log entries to the state machine. Raft guarantees that the
	// entries have been committed by the majority of the cluster and are durable.
	// If the Apply method returns an error, the Raft instance will not advance the
	// last applied index and may attempt to apply the same entries again, so all calls
	// to Apply should be idempotent.
	Apply(entries []*Entry) error

	// Create a snapshot of the current state of the application. The snapshot should
	// include all of the data that is needed to bring the node up to date to and
	// including the last applied index (the index passed into CreateSnapshot).
	CreateSnapshot(term, index uint64) (*Snapshot, error)
}
