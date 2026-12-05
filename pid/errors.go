package pid

import "errors"

var (
	ErrLength      = errors.New("pid must be 16 bytes")
	ErrInvalidIP   = errors.New("invalid ip address")
	ErrInvalidType = errors.New("invalid PID type")
)
