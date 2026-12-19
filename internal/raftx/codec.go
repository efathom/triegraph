package raftx

import (
	"encoding/binary"
	"fmt"

	"google.golang.org/protobuf/proto"
)

// unmarshalConfChange decodes a raftpb conf-change entry. raftpb is
// generated for protobuf-v2 (protoimpl), so the v2 runtime is the correct
// unmarshaller for both ConfChange and ConfChangeV2.
func unmarshalConfChange(data []byte, m proto.Message) error {
	return proto.Unmarshal(data, m)
}

// Proposal envelope: | proposer:8 | seq:8 | payload |
//
// Every EntryNormal this package proposes is enveloped, including the ones
// from Propose, which use seq 0 to mean "no waiter". A log where some entries
// are enveloped and some are raw would need a discriminator that raw payload
// bytes do not have.
//
// The proposer's node id is in there because every replica applies every
// entry: without it, node 1 would wake its own caller registered under
// sequence 5 when node 2's sequence 5 committed.
const proposalHdrLen = 16

func encodeProposal(proposer, seq uint64, data []byte) []byte {
	out := make([]byte, proposalHdrLen+len(data))
	binary.BigEndian.PutUint64(out[0:8], proposer)
	binary.BigEndian.PutUint64(out[8:16], seq)
	copy(out[proposalHdrLen:], data)
	return out
}

func decodeProposal(b []byte) (proposer, seq uint64, payload []byte, err error) {
	if len(b) < proposalHdrLen {
		return 0, 0, nil, fmt.Errorf(
			"raftx: proposal entry is %d bytes, want at least %d", len(b), proposalHdrLen)
	}
	return binary.BigEndian.Uint64(b[0:8]),
		binary.BigEndian.Uint64(b[8:16]),
		b[proposalHdrLen:], nil
}

// encodeReadCtx builds the opaque context raft echoes back with a ReadState.
// Same shape as a proposal header and drawn from the same counter, so a read
// barrier can never be keyed the same as another node's.
func encodeReadCtx(node, seq uint64) []byte {
	out := make([]byte, 16)
	binary.BigEndian.PutUint64(out[0:8], node)
	binary.BigEndian.PutUint64(out[8:16], seq)
	return out
}

// EntryPayload is the state machine's command in a normal log entry, as
// Apply is handed it: the entry's data without the proposal header. It lets
// a caller replay entries read from the log through its own apply.
func EntryPayload(data []byte) ([]byte, error) {
	_, _, payload, err := decodeProposal(data)
	return payload, err
}
