package pd

import (
	"errors"
	"fmt"
	"sort"

	"google.golang.org/protobuf/proto"

	"triegraph/internal/rpc"
)

// ErrNamespaceFull means a catalog namespace has handed out all 65535 ids.
var ErrNamespaceFull = errors.New("pd: catalog namespace has no free id")

// maxNameID is the largest catalog id: catalog ids are uint16 on disk, and
// 0 is never valid (it is what an unset id reads as).
const maxNameID = 0xFFFF

// maxWantID is the largest id a registration may ask for. The top id is
// reserved to the high-water allocator: one migrating name that wanted it
// would put the high-water mark at the ceiling and push every later new
// name into the gaps, which are what other migrating stores want.
const maxWantID = maxNameID - 1

// Name is one registered catalog name. Once registered it never changes,
// which is what lets every node cache it without invalidation.
type Name struct {
	NS   uint8
	Name string
	ID   uint16
}

// nameSpace is one catalog namespace's registry.
type nameSpace struct {
	toID   map[string]uint16
	toName map[uint16]string
	// high is the largest id handed out. New names go above it, not into
	// the lowest gap: a gap below it is an id some store being migrated in
	// (want_id) may still hold, and taking it would force that store's
	// name to move.
	high uint16
}

func newNameSpace() *nameSpace {
	return &nameSpace{toID: map[string]uint16{}, toName: map[uint16]string{}}
}

// names is the whole registry, by namespace.
type names map[uint8]*nameSpace

func (r names) space(ns uint8) *nameSpace {
	sp, ok := r[ns]
	if !ok {
		sp = newNameSpace()
		r[ns] = sp
	}
	return sp
}

func (r names) put(ns uint8, name string, id uint16) {
	sp := r.space(ns)
	sp.toID[name], sp.toName[id] = id, name
	if id > sp.high {
		sp.high = id
	}
}

// register assigns name an id, or returns the one it already has. It runs
// inside Apply, so it must decide from the registry alone: every replica
// applies the same commands to the same registry and so picks the same id.
func (r names) register(ns uint8, name string, want uint16) (uint16, error) {
	sp := r.space(ns)
	if id, ok := sp.toID[name]; ok {
		// Already registered -- by a retry, or by a concurrent first
		// registration that committed before this one. Keeping the first
		// id is the whole point; want is ignored.
		return id, nil
	}
	id, err := sp.pick(want)
	if err != nil {
		return 0, fmt.Errorf("%w: ns %d, registering %q", err, ns, name)
	}
	r.put(ns, name, id)
	return id, nil
}

// pick chooses a free id: want if it is free, else one above the
// high-water mark, else -- only once the top id is taken -- the lowest gap.
func (sp *nameSpace) pick(want uint16) (uint16, error) {
	if want != 0 {
		if _, taken := sp.toName[want]; !taken {
			return want, nil
		}
	}
	if sp.high < maxNameID {
		return sp.high + 1, nil
	}
	for id := uint16(1); id < maxNameID; id++ {
		if _, taken := sp.toName[id]; !taken {
			return id, nil
		}
	}
	return 0, ErrNamespaceFull
}

// list returns every name, ordered by (ns, id) so two snapshots of the same
// registry are byte-identical.
func (r names) list() []Name {
	var out []Name
	for ns, sp := range r {
		for id, name := range sp.toName {
			out = append(out, Name{NS: ns, Name: name, ID: id})
		}
	}
	sort.Slice(out, func(i, j int) bool {
		if out[i].NS != out[j].NS {
			return out[i].NS < out[j].NS
		}
		return out[i].ID < out[j].ID
	})
	return out
}

func namesToPb(ns []Name) []*rpc.Name {
	out := make([]*rpc.Name, len(ns))
	for i, n := range ns {
		out[i] = &rpc.Name{Ns: uint32(n.NS), Name: n.Name, Id: uint32(n.ID)}
	}
	return out
}

// NameID returns the registered id of (ns, name).
func (s *State) NameID(ns uint8, name string) (uint16, bool) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	sp, ok := s.names[ns]
	if !ok {
		return 0, false
	}
	id, ok := sp.toID[name]
	return id, ok
}

// IDName returns the name registered at (ns, id).
func (s *State) IDName(ns uint8, id uint16) (string, bool) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	sp, ok := s.names[ns]
	if !ok {
		return "", false
	}
	name, ok := sp.toName[id]
	return name, ok
}

// Names returns every registered name, ordered by (ns, id).
func (s *State) Names() []Name {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.names.list()
}

// validName checks the (ns, name) half of any registry entry or command.
func validName(ns uint32, name string) error {
	switch {
	case ns == 0 || ns > 0xFF:
		return fmt.Errorf("pd: catalog namespace %d is not in 1..255", ns)
	case name == "":
		return errors.New("pd: a catalog name must not be empty")
	}
	return nil
}

// validRegistration checks what a register_name command must satisfy. Both
// the server (to answer InvalidArgument) and the apply (to reject a command
// that got past an older server) run it.
func validRegistration(ns uint32, name string, want uint32) error {
	if err := validName(ns, name); err != nil {
		return err
	}
	if want > maxWantID {
		return fmt.Errorf("pd: wanted catalog id %d is above the ceiling %d", want, maxWantID)
	}
	return nil
}

// validEntry checks one registered name, as a snapshot or a GetNames
// response carries it.
func validEntry(n *rpc.Name) error {
	if err := validName(n.GetNs(), n.GetName()); err != nil {
		return err
	}
	if n.GetId() == 0 || n.GetId() > maxNameID {
		return fmt.Errorf("pd: catalog id %d is not in 1..%d", n.GetId(), maxNameID)
	}
	return nil
}

// EncodeRegisterName builds the register_name command. It carries the wish,
// not an id: the id is chosen by the apply from replicated state, which is
// the only place every PD replica is guaranteed to choose the same one.
func EncodeRegisterName(ns uint8, name string, want uint16) ([]byte, error) {
	return proto.Marshal(&rpc.PdCommand{Cmd: &rpc.PdCommand_RegisterName{RegisterName: &rpc.RegisterName{
		Ns: uint32(ns), Name: name, WantId: uint32(want),
	}}})
}

// namesFromSnapshot rebuilds the registry from a snapshot's names.
//
// A snapshot is this build's own output, but it crosses the network, and a
// bad one must be refused rather than installed: an invalid entry is an id
// nothing can resolve, and a repeated (ns, name) or (ns, id) would leave
// the two directions of the registry disagreeing -- a name resolving to an
// id that resolves to some other name.
func namesFromSnapshot(in []*rpc.Name) (names, error) {
	reg := names{}
	for _, n := range in {
		if err := validEntry(n); err != nil {
			return nil, fmt.Errorf("pd: snapshot holds an invalid catalog name %v: %w", n, err)
		}
		ns, name, id := uint8(n.GetNs()), n.GetName(), uint16(n.GetId())
		sp := reg.space(ns)
		if prev, dup := sp.toID[name]; dup {
			return nil, fmt.Errorf("pd: snapshot names %q in ns %d twice, at ids %d and %d", name, ns, prev, id)
		}
		if prev, dup := sp.toName[id]; dup {
			return nil, fmt.Errorf("pd: snapshot gives id %d in ns %d two names, %q and %q", id, ns, prev, name)
		}
		reg.put(ns, name, id)
	}
	return reg, nil
}
