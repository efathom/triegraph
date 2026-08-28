package exec

// DefaultMetaFetchRows is how many child rows one prefetch block holds.
//
// The same trade-off as ExpandRemote's block size — fewer requests against
// a longer wait before the first row leaves — and deliberately the same
// number, because the two operators sit in the same pipeline and a
// mismatched pair would interleave badly for no reason anyone could name.
const DefaultMetaFetchRows = 512

// Prefetcher warms a cache for a batch of vertices.
//
// An interface rather than *MetaFetcher so this operator can be tested
// against a recorder: what is under test is "does it batch and stay
// invisible", which has nothing to do with the network.
type Prefetcher interface {
	Fetch(vids []uint64) error
}

// PropertyFetch warms vertex metadata a block of rows at a time.
//
// It sits below whatever reads attributes. The routed metadata sources are
// correct on their own but resolve one vertex per lookup, so a projection
// over ten thousand distinct remote vertices is ten thousand round trips;
// this operator turns that into one request per partition per block.
//
// It is INVISIBLE to the stream: the rows out are the rows in, same order
// and same count. It is a side effect on a cache, and any change it makes
// to the stream is a bug.
type PropertyFetch struct {
	child Operator
	f     Prefetcher
	vars  []string

	batchRows int

	rows []Row
	pos  int
	err  error
	done bool
}

var _ Operator = (*PropertyFetch)(nil)

// NewPropertyFetch warms the vertices bound to vars.
func NewPropertyFetch(child Operator, f Prefetcher, vars []string) *PropertyFetch {
	return &PropertyFetch{child: child, f: f, vars: vars, batchRows: DefaultMetaFetchRows}
}

func (p *PropertyFetch) Next() bool {
	if p.err != nil {
		return false
	}
	for {
		if p.pos < len(p.rows) {
			p.pos++
			return true
		}
		if p.done || !p.refill() {
			return false
		}
	}
}

// refill pulls the next block and warms it in one pass.
func (p *PropertyFetch) refill() bool {
	p.rows = p.rows[:0]
	p.pos = 0

	seen := map[uint64]struct{}{}
	vids := make([]uint64, 0, p.batchRows)
	for len(p.rows) < p.batchRows && p.child.Next() {
		r := p.child.Row()
		p.rows = append(p.rows, r)
		for _, v := range p.vars {
			vid, ok := r[v].AsVID()
			if !ok {
				// Not a vertex. A variable can hold a projected scalar by
				// the time this operator sees it, and refusing would break
				// a legal query.
				continue
			}
			if _, dup := seen[vid]; dup {
				continue
			}
			seen[vid] = struct{}{}
			vids = append(vids, vid)
		}
	}
	if err := p.child.Err(); err != nil {
		p.err = err
		return false
	}
	if len(p.rows) < p.batchRows {
		p.done = true
	}
	if len(p.rows) == 0 {
		return false
	}
	if len(vids) > 0 {
		if err := p.f.Fetch(vids); err != nil {
			// Fatal, not skipped. The lookups this was warming are about to
			// happen anyway; letting the block through with a cold cache
			// turns one clear error into a stampede that all fail the same
			// way, and the first one a caller sees is then arbitrary.
			p.err = err
			return false
		}
	}
	return true
}

func (p *PropertyFetch) Row() Row { return p.rows[p.pos-1] }

func (p *PropertyFetch) Err() error {
	if p.err != nil {
		return p.err
	}
	return p.child.Err()
}

func (p *PropertyFetch) Close() {
	p.rows = nil
	p.child.Close()
}
