package raft

import "errors"

var (
	ErrParseVarint      = errors.New("could not parse varint")
	ErrUnknownEntryType = errors.New("unknown entry type")
)
