package raftx

import (
	"google.golang.org/protobuf/proto"
)

// unmarshalConfChange decodes a raftpb conf-change entry. raftpb is
// generated for protobuf-v2 (protoimpl), so the v2 runtime is the correct
// unmarshaller for both ConfChange and ConfChangeV2.
func unmarshalConfChange(data []byte, m proto.Message) error {
	return proto.Unmarshal(data, m)
}
