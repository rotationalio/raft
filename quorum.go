package raft

import "go.rtnl.ai/raft/pid"

// HardState contains the persistent state of a raft node.
type HardState struct {
	Term        uint64  `json:"term"`   // The last known term of the of the replica
	Vote        pid.PID `json:"vote"`   // The vote of the replica (if made) in the last term
	CommitIndex uint64  `json:"commit"` // The index of the highest log entry known to be committed by the majority of the cluster
}

// Quorum represents a configuration of the peers and replicas in the cluster that
// make state machine decisions (or apply them). Since Raft supports online changes in
// configuration, the Quorum must be saved to disk and restored after a restart to
// ensure the node is behaving as expected.
type Quorum struct {
	Peers    []pid.PID `json:"peers"`    // Nodes that vote as members of the quorum (e.g. voters).
	Replicas []pid.PID `json:"replicas"` // Nodes that learn of state machine decisions but do not vote (e.g. learners).
	Outgoing []pid.PID `json:"outgoing"` // Peers that are departing the quorum and will no longer receive messages.
	Demoted  []pid.PID `json:"demoted"`  // Peers that are becoming learners and will no longer vote.
}
