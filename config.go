package raft

import (
	"errors"

	"go.rtnl.ai/raft/pid"
)

// Configures the Raft node and its components.
type Config struct {
	// ID is the identity of the local raft node, it must be unique within the cluster
	// and a non-zero value.
	ID pid.PID

	// The Dispatcher, Storage, and StateMachine components are the required interface
	// components that must be provided by the application.
	Dispatcher   Dispatcher
	Storage      Storage
	StateMachine StateMachine

	// The application may specify custom tickers for the heartbeat and election
	// timeouts, and if specified, the tick configurations will be ignored.
	Heartbeat Ticker
	Election  Ticker

	// PreVote enables the Pre-Vote algorithm to prevent disruption when a node that
	// has been partitioned from the rest of the cluster becomes available again.
	PreVote bool

	// ReadOption specifies how read-only requests are processed.
	//
	// ReadLinearizable guarantees linearizable reads by waiting for a leader to commit
	// a read request with the quorum. It is the default option if not set.
	//
	// ReadLeader allows read-only requests to be processed by the leader without
	// waiting for the quorum but can be affected by clock drift and introduces a the
	// possibility of stale reads if the leader is not the current leader and has been
	// partitioned from the rest of the cluster.
	//
	// ReadFollower allows read-only requests to be processed by any node without
	// waiting for the quorum, and while guaranteeing fast reads, is susceptible to
	// stale reads and other forms of read inconsistency.
	ReadOption ReadOption

	// If true, followers will drop proposals rather than forwarding them to the leader.
	// This is useful for the case where the Raft leader is used to compute the data
	// for a proposal (e.g. to ensure monotonic data).
	DisableProposalForwarding bool
}

type ReadOption uint8

const (
	ReadLinearizable ReadOption = iota
	ReadLeader
	ReadFollower
)

// Validate validates the configuration and returns an error if it is invalid.
func (c *Config) Validate() (err error) {
	if c.ID.IsZero() {
		err = errors.Join(err, ErrIDRequired)
	}
	if c.Dispatcher == nil {
		err = errors.Join(err, ErrDispatcherRequired)
	}
	if c.Storage == nil {
		err = errors.Join(err, ErrStorageRequired)
	}
	if c.StateMachine == nil {
		err = errors.Join(err, ErrStateMachineRequired)
	}
	return err
}
