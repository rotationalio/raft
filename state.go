package raft

type State uint8

const (
	StateFollower State = iota
	StateCandidate
	StateLeader
	StatePreCandidate
	StateBootstrapping
	StateShutdown
	stateTypeTerminator
)

var stateTypeStrings = [...]string{
	"Follower", "Candidate", "Leader", "PreCandidate", "Bootstrapping", "Shutdown",
}

func (s State) String() string {
	if s >= stateTypeTerminator {
		return "Unknown"
	}
	return stateTypeStrings[s]
}
