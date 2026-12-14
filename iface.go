package raft

import (
	"context"
	"io"
)

// Dispatcher is an interface that must be implemented by the application to send
// messages to other nodes in the cluster. The Raft implementation does not have a
// defined network interface, but relies on the application to transport messages
// between peers and replicas. Replies to messages should be sent back to the Raft
// node via its Recv() method.
//
// If any dispatcher method returns an error other than sentinel errors described by the
// method itself, the raft instance will determine that it is offline and become
// inoperable. The application should cleanup and recover/restart in this case.
//
// The application owns the lifetime of the dispatcher and is responsible for ensuring
// it is ready to send messages before the Register method is called during bootstrap.
// If messages are received before Register is called, the dispatcher should respond
// with an unavailable error (e.g. HTTP 503) and the remote node should retry later.
type Dispatcher interface {
	// Send the specified message to the recipient identified by the message's To field.
	// Send should return an error only for fatal transport failure and must not block
	// on the network; instead the message should be enqueued to be sent for delivery
	// and any replies should be sent back to the node via its Recv() method. If the
	// message queue is full, the message should be dropped rather than applying
	// backpressure. The dispatcher owns the message after Send returns.
	Send(message *Message) error

	// Register is called once by the raft node during bootstrap to register itself as
	// the receiver of any incoming messages or replies to messages sent by the node
	// from the dispatcher. The dispatcher must continue to call the Recv method for
	// incoming messages until the Receiver.Recv method returns ErrStopped.
	Register(Receiver) error
}

// Storage is an interface that may be implemented by the application to retrieve
// distributed log entries, snapshots, and state from a persistent store.
//
// If any Storage method returns an error other than sentinel errors described by the
// method itself, the raft instance will become inoperable and the application should
// cleanup and recover/restart in this case.
type Storage interface {
	// Returns the last persisted state information, which may be nil to indicate that
	// no hard state has been persisted yet.
	HardState(ctx context.Context) (*HardState, error)

	// Returns the last committed quorum configuration information and is used at
	// startup to allow the node to catch up with any online quorum changes. The
	// returned state must not be nil; if no quorum information has been saved, then
	// an empty Quorum should be returned instead.
	Quorum(ctx context.Context) (*Quorum, error)

	// Persists the current state of the raft node to storage. If either the hard state
	// or the quorum configuration is nil, then it should be treated as no change from
	// what was previously persisted. Persist should be durable (e.g. flushed to disk)
	// if no error is returned.
	Persist(ctx context.Context, hardState *HardState, quorum *Quorum) error

	// Appends the new entries to storage. Appends should be durable (e.g. flushed to
	// disk) if no error is returned. If the entries conflict with a suffix of its log,
	// the Storage should overwrite the existing entries from entries[0].Index onwards
	// and truncate any entries that follow.
	Append(ctx context.Context, entries []*Entry) error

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
	Entries(ctx context.Context, startIndex, endIndex, maxSize uint64) ([]*Entry, error)

	// Term returns the term of entry at index, which must be in the range of
	// [FirstIndex()-1, LastIndex()]. The term of the entry before the first index must
	// be stored for algorithmic purposes even though the rest of the entry may not be
	// available.
	Term(ctx context.Context, index uint64) (uint64, error)

	// FirstIndex returns the index of the first entry in the log that can be retrieved
	// using Entries (older entries may have been compacted into the latest snapshot).
	FirstIndex(ctx context.Context) (uint64, error)

	// Returns the index of the last entry in the log.
	LastIndex(ctx context.Context) (uint64, error)

	// Snapshot returns the most recent snapshot. If snapshot is temporarily
	// unavailable, it should return ErrSnapshotNotReady, so that the raft node can
	// retry after a delay.
	Snapshot(ctx context.Context) (*Snapshot, error)

	// Save overwrites the contents of the storage object with the provided
	// snapshot; this is the snapshot that should be used to bring the node up to date.
	Save(ctx context.Context, snapshot *Snapshot) error

	// Compact discards all log entries prior to compactIndex. The caller must ensure
	// that it does not compact an index greater than the last applied index.
	Compact(ctx context.Context, compactIndex uint64) error
}

// StateMachine is an interface that must be implemented by the application to apply
// log entries that are committed by the Raft node and to provide a snapshot of the
// current state of the application. For example consider an application that maintains
// a key-value store. Entries in the distributed log hold commands such as Put, Get, or
// Set and committed entries are applied to the state machine to update the key-value
// store. The state machine CreateSnapshot command would return the current value for
// all keys in the store at the specified index so that the snapshot can be used
// to bring other nodes up to date without having to replay the entire log of entries.
//
// NOTE: this is an external state machine to the internal state machine of the raft
// node. Whereas the raft state machine is responsible for managing the consensus
// algorithm and internal state such as the current term and commit index, this
// interface is about the external state that is modified only by committed log entries.
type StateMachine interface {
	// Apply the committed log entries to the state machine. Raft guarantees that the
	// entries have been committed by the majority of the cluster and are durable.
	// If the Apply method returns an error, the Raft instance will not advance the
	// last applied index and may attempt to apply the same entries again, so all calls
	// to Apply should be idempotent.
	//
	// Note that Apply will only receive EntryNormal messages, therefore while the
	// entry indices will be monotonically increasing, they may not be contiguous.
	Apply(ctx context.Context, entries []*Entry) error

	// Create a snapshot of the current state of the application. The snapshot should
	// include all of the data that is needed to bring the node up to date to and
	// including the last applied index (the index passed into CreateSnapshot).
	CreateSnapshot(ctx context.Context, term, index uint64) (io.ReadCloser, error)

	// Restore the state machine to the specified snapshot. An error should be returned
	// if the snapshot is not valid, there is a problem restoring the state machine, or
	// the snapshot is too old with respect to the current state to be applied.
	Restore(ctx context.Context, snapshot *Snapshot) error
}

// Ticker is an interface that can be implemented by the application to signal the
// Raft instance that some time based event has occurred, namely heartbeat timeouts and
// election timeouts.
type Ticker interface {
	// Start the ticker and call the tick function at each tick. It is the tickers
	// responsibility to set the tick rate and include any jitter or randomization.
	// NOTE: tick never blocks and is safe from any concurrent calls. If a tick call
	// would be blocked by its queue the tick itself will be dropped.
	Start(tick func()) error

	// Interrupt the ticker and reset the timer so that the next tick will not occur at
	// its scheduled time but one full interval from the interrupt.
	// E.g. to prevent a heartbeat timeout from occurring.
	//
	// Interrupt is called from the event loop and must not wait on an in-flight tick.
	Interrupt() error

	// Stop the ticker from calling the tick function and clean up any resources.
	// The ticker should be able to be restarted after being stopped.
	//
	// Stop is called from the event loop and must not wait on an in-flight tick.
	Stop() error
}

// Receiver is an interface that the raft Node implements to receive messages from the
// dispatcher. This interface allows the node to register itself to other interfaces.
type Receiver interface {
	// Recv is safe for concurrent use to send messages to the node. A nil error
	// means that the message was enqueued but not yet processed. The Recv method blocks
	// for backpressure until ctx is Done, and if the Raft node stops an ErrStopped
	// error is returned which should cause the application to stop sending messages.
	//
	// Recv must not be called synchronously from inside Send to prevent deadlocks.
	Recv(ctx context.Context, message *Message) error
}

// Proposer is an interface that the raft Node implements to allow external components
// to propose commands for new log entries to be committed by the quorum.
type Proposer interface {
	// Propose a new entry for the distributed log. The proposed entry will be committed
	// by the quorum and applied to the state machine. The entry will belong to the
	// raft system if no error is returned and the caller should not modify the slice.
	// The context is used only for the duration of the Propose call, when the entry
	// is enqueued for commit, the Propose command is not synchronous and commits are
	// detected when Raft applies the entry to the state machine. Any state that the
	// application needs to track the entry should be stored in the data.
	Propose(ctx context.Context, entry []byte) error
}
