package raft

import "errors"

var (
	ErrParseVarint = errors.New("could not parse varint")
)
