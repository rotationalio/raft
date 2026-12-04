package raft

import "go.rtnl.ai/raft/lani"

//============================================================================
// Data Serialization Version
//============================================================================

const version uint8 = 1

func checkVersion(decoder *lani.Decoder) (err error) {
	var v uint8
	if v, err = decoder.DecodeUint8(); err != nil {
		return err
	}
	if v != version {
		return ErrEncodingVersion
	}
	return nil
}
