// Package pattern models the Cypher MATCH pattern graph and its
// decomposition into join subplans (spec §8.3): cyclic SCCs route to
// WCOJ (LTJ) evaluation, acyclic components to binary joins.
package pattern

// Graph is a parsed MATCH pattern: variables as nodes, pattern
// relationships as arcs. Undirected patterns contribute both arcs.
type Graph struct {
	Vars []string
	Arcs [][2]int // (from, to) indices into Vars
}

// SCCs returns the strongly connected components (Tarjan's algorithm),
// each as a slice of variable indices. Recursive implementation — pattern
// graphs are tiny (dozens of variables), so stack depth is irrelevant.
func (g Graph) SCCs() [][]int {
	n := len(g.Vars)
	adj := make([][]int, n)
	for _, a := range g.Arcs {
		adj[a[0]] = append(adj[a[0]], a[1])
	}

	var (
		index   = make([]int, n)
		low     = make([]int, n)
		onStack = make([]bool, n)
		stack   []int
		sccs    [][]int
		counter int
	)
	for i := range index {
		index[i] = -1
	}

	var strongconnect func(v int)
	strongconnect = func(v int) {
		index[v], low[v] = counter, counter
		counter++
		stack = append(stack, v)
		onStack[v] = true
		for _, w := range adj[v] {
			if index[w] == -1 {
				strongconnect(w)
				low[v] = min(low[v], low[w])
			} else if onStack[w] {
				low[v] = min(low[v], index[w])
			}
		}
		if low[v] == index[v] {
			var scc []int
			for {
				w := stack[len(stack)-1]
				stack = stack[:len(stack)-1]
				onStack[w] = false
				scc = append(scc, w)
				if w == v {
					break
				}
			}
			sccs = append(sccs, scc)
		}
	}
	for v := 0; v < n; v++ {
		if index[v] == -1 {
			strongconnect(v)
		}
	}
	return sccs
}

// IsCyclic reports whether the SCC contains a cycle: size > 1, or a
// self-loop. Cyclic SCCs are the WCOJ routing condition (spec §8.4).
func (g Graph) IsCyclic(scc []int) bool {
	if len(scc) > 1 {
		return true
	}
	v := scc[0]
	for _, a := range g.Arcs {
		if a[0] == v && a[1] == v {
			return true
		}
	}
	return false
}
