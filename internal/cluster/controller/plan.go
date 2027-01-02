package controller

// The rebalance planner. Given the current partition placement and the set
// of nodes eligible to receive partitions, it computes the MINIMAL set of
// moves that balances owned partition count across those nodes. Pure and
// deterministic: the same inputs always yield the same plan, which is what
// makes the whole scheme level-triggered — the controller can recompute
// every tick and converge, never oscillate.
//
// Minimality. With T movable partitions over R receivers the balanced state
// gives each receiver either floor(T/R) or ceil(T/R). The number of moves
// equals the total surplus above capacity, which is the least any algorithm
// could do: a partition already on a node within its capacity is never
// touched. Nodes already holding the most keep the ceil slots, so we move
// off exactly the overflow and nothing more.
//
// Idempotency under in-flight moves. A partition mid-move (Owner=A,
// Target=B) is counted at B, not A, and is excluded from the movable pool.
// So a plan computed while moves are running already accounts for where
// those partitions are going and will not redundantly move more off A. When
// the in-flight moves complete the counts are unchanged — the plan has
// reached its fixpoint.
//
// Decommission is the same algorithm: a draining node is simply absent from
// the receiver set, so its capacity is zero and every partition it owns is
// shed to the receivers.
//
// Which partitions. The counts fix how many partitions each node sheds and
// receives, not which. Each move is the one that, in order, adds the fewest
// fan-out parent/child pairs sharing a node, and best evens out its own
// topic across the nodes. Picking by topic name alone, as v3.2.x did, could
// gather one topic's partitions on one node while the node counts looked
// balanced.

import (
	"slices"
	"sort"
)

// PartitionRef identifies one partition instance.
type PartitionRef struct {
	Topic     string
	Partition int
}

// RebalanceMove is one planned relocation: the partition moves From→To.
type RebalanceMove struct {
	Partition PartitionRef
	From      string
	To        string
}

// PlanInput is the settled cluster placement the planner balances.
type PlanInput struct {
	// Load is the effective partition count per LIVE node: settled
	// partitions counted at their owner, in-flight ones at their target.
	// Dead nodes are absent (their partitions wait for the node to return
	// and rejoin a later plan). Must include every receiver, even at zero.
	Load map[string]int
	// Movable lists the settled partitions each node owns that MAY move
	// (owner alive, not already in-flight). In-flight partitions are
	// excluded so a running move is never re-planned.
	Movable map[string][]PartitionRef
	// Receivers are the nodes eligible to receive partitions: alive and
	// not draining. A node in Load/Movable but not here (a draining node)
	// gets capacity zero and sheds everything.
	Receivers []string
	// Holders is the node each partition is on, or is moving to when it is
	// in flight, by topic and partition. Partitions of dead owners are
	// included; a node absent from Load and Receivers is ignored.
	Holders map[string]map[int]string
	// Twins returns the partitions that should not share a node with the
	// given one: a fan-out child's same-index parent partition, or a
	// parent's same-index partition in each child. Nil means none. It is a
	// preference, never a hard constraint: balance always wins.
	Twins func(PartitionRef) []PartitionRef
	// Limit caps the moves returned, 0 for no cap. A capped plan is the
	// start of the full one.
	Limit int
}

// PlanRebalance returns the minimal moves that balance owned partition
// count across the receivers. Empty when already balanced or when no
// receiver can take work.
func PlanRebalance(in PlanInput) []RebalanceMove {
	receivers := append([]string(nil), in.Receivers...)
	sort.Strings(receivers)
	if len(receivers) == 0 {
		return nil
	}

	// Total movable load = everything on live nodes (receivers + draining).
	total := 0
	for _, n := range receivers {
		total += in.Load[n]
	}
	for node, count := range in.Load {
		if !contains(receivers, node) {
			total += count // draining node: its load must be absorbed
		}
	}

	caps := capacities(receivers, in.Load, total)

	// Surplus to shed per node, and open slots per receiver. Draining nodes
	// (capacity 0) shed everything; over-capacity receivers the overflow.
	var shedding []string
	surplus, sheds := map[string]int{}, 0
	for _, node := range sortedKeys(in.Movable) {
		if n := len(in.Movable[node]) - caps[node]; n > 0 {
			shedding = append(shedding, node)
			surplus[node] = n
			sheds += n
		}
	}
	if sheds == 0 {
		return nil
	}
	if in.Limit > 0 {
		sheds = min(sheds, in.Limit)
	}
	deficit := make(map[string]int, len(receivers))
	for _, r := range receivers {
		deficit[r] = max(caps[r]-in.Load[r], 0)
	}

	c := newChooser(in, receivers, shedding, surplus, deficit)
	moves := make([]RebalanceMove, 0, sheds)
	for len(moves) < sheds {
		m, ok := c.next()
		if !ok {
			break // no receiver has room
		}
		moves = append(moves, m)
	}
	return moves
}

// chooser picks the moves of one plan, one at a time, each against the
// placement the earlier ones leave. Nodes and topics are small integers in
// it: every pick scans every partition of every shedding node.
type chooser struct {
	nodes    []string       // index → node ID, sorted
	nodeIdx  map[string]int // node ID → index
	receiver []int          // receiver indexes, in ID order
	deficit  []int          // open slots per node
	sheds    []shedNode     // in node ID order
	perNode  [][]int        // topic index → partitions per node
	topicIdx map[string]int
	twins    func(PartitionRef) []PartitionRef
}

// shedNode is a node with partitions to shed.
type shedNode struct {
	node    int
	surplus int
	parts   []candidate // sorted by topic, partition
}

// candidate is a partition that may move.
type candidate struct {
	ref    PartitionRef
	topic  int
	twinAt []int // node index of each twin, -1 when its node is not in the plan
	moved  bool
}

func newChooser(in PlanInput, receivers, shedding []string, surplus, deficit map[string]int) *chooser {
	c := &chooser{nodeIdx: map[string]int{}, topicIdx: map[string]int{}, twins: in.Twins}
	for _, set := range [][]string{receivers, sortedKeys(in.Movable)} {
		for _, n := range set {
			if _, ok := c.nodeIdx[n]; !ok {
				c.nodeIdx[n] = -1
				c.nodes = append(c.nodes, n)
			}
		}
	}
	sort.Strings(c.nodes)
	for i, n := range c.nodes {
		c.nodeIdx[n] = i
	}
	c.deficit = make([]int, len(c.nodes))
	for _, r := range receivers {
		i := c.nodeIdx[r]
		c.receiver = append(c.receiver, i)
		c.deficit[i] = deficit[r]
	}
	for _, n := range shedding {
		s := shedNode{node: c.nodeIdx[n], surplus: surplus[n], parts: make([]candidate, 0, len(in.Movable[n]))}
		for _, ref := range in.Movable[n] {
			s.parts = append(s.parts, candidate{ref: ref, topic: c.topic(in, ref.Topic), twinAt: c.twinNodes(in, ref)})
		}
		sort.Slice(s.parts, func(i, j int) bool { return less(s.parts[i].ref, s.parts[j].ref) })
		c.sheds = append(c.sheds, s)
	}
	return c
}

// topic returns the topic's index, counting its partitions per node the
// first time it is asked for.
func (c *chooser) topic(in PlanInput, name string) int {
	if i, ok := c.topicIdx[name]; ok {
		return i
	}
	counts := make([]int, len(c.nodes))
	for _, holder := range in.Holders[name] {
		if n, ok := c.nodeIdx[holder]; ok {
			counts[n]++
		}
	}
	c.topicIdx[name] = len(c.perNode)
	c.perNode = append(c.perNode, counts)
	return len(c.perNode) - 1
}

func (c *chooser) twinNodes(in PlanInput, ref PartitionRef) []int {
	if in.Twins == nil {
		return nil
	}
	var at []int
	for _, twin := range in.Twins(ref) {
		n, ok := c.nodeIdx[in.Holders[twin.Topic][twin.Partition]]
		if !ok {
			n = -1
		}
		at = append(at, n)
	}
	return at
}

// next picks the best move left and records it. The best adds the fewest
// twin pairs sharing a node, then takes its topic from where it has most
// partitions to where it has fewest. Ties go to the lower source node ID,
// topic and partition, and for one partition to the receiver with the most
// room, then the lower node ID, so the plan is deterministic.
func (c *chooser) next() (RebalanceMove, bool) {
	var (
		from  *shedNode
		part  *candidate
		to    int
		score [2]int
	)
	for i := range c.sheds {
		s := &c.sheds[i]
		if s.surplus == 0 {
			continue
		}
		for j := range s.parts {
			p := &s.parts[j]
			if p.moved {
				continue
			}
			counts, here := c.perNode[p.topic], sharing(p.twinAt, s.node)
			for _, r := range c.receiver {
				if c.deficit[r] == 0 || r == s.node {
					continue
				}
				got := [2]int{sharing(p.twinAt, r) - here, counts[r] - counts[s.node]}
				better := part == nil || got[0] < score[0] || (got[0] == score[0] && got[1] < score[1])
				if better || (got == score && part == p && c.deficit[r] > c.deficit[to]) {
					from, part, to, score = s, p, r, got
				}
			}
		}
	}
	if part == nil {
		return RebalanceMove{}, false
	}
	part.moved = true
	from.surplus--
	c.deficit[to]--
	c.perNode[part.topic][from.node]--
	c.perNode[part.topic][to]++
	c.retwin(part.ref, from.node, to)
	return RebalanceMove{Partition: part.ref, From: c.nodes[from.node], To: c.nodes[to]}, true
}

// retwin tells the twins of a partition that it moved.
func (c *chooser) retwin(ref PartitionRef, from, to int) {
	if c.twins == nil {
		return
	}
	for _, twin := range c.twins(ref) {
		for i := range c.sheds {
			parts := c.sheds[i].parts
			j := sort.Search(len(parts), func(k int) bool { return !less(parts[k].ref, twin) })
			if j == len(parts) || parts[j].ref != twin {
				continue
			}
			if k := slices.Index(parts[j].twinAt, from); k >= 0 {
				parts[j].twinAt[k] = to
			}
		}
	}
}

// sharing counts the twins on a node.
func sharing(twinAt []int, node int) int {
	n := 0
	for _, at := range twinAt {
		if at == node {
			n++
		}
	}
	return n
}

// capacities assigns each receiver floor(total/R) plus, for the receivers
// currently holding the most, one of the R−remainder extra slots — so the
// nodes that already hold the ceil count keep it and don't shed needlessly.
func capacities(receivers []string, load map[string]int, total int) map[string]int {
	r := len(receivers)
	base, rem := total/r, total%r
	caps := make(map[string]int, r)
	for _, n := range receivers {
		caps[n] = base
	}
	// Hand the +1 slots to the highest-loaded receivers (ties broken by ID
	// for determinism).
	ranked := append([]string(nil), receivers...)
	sort.Slice(ranked, func(i, j int) bool {
		if load[ranked[i]] != load[ranked[j]] {
			return load[ranked[i]] > load[ranked[j]]
		}
		return ranked[i] < ranked[j]
	})
	for i := range rem {
		caps[ranked[i]]++
	}
	return caps
}

func contains(sorted []string, s string) bool {
	i := sort.SearchStrings(sorted, s)
	return i < len(sorted) && sorted[i] == s
}

func sortedKeys(m map[string][]PartitionRef) []string {
	out := make([]string, 0, len(m))
	for k := range m {
		out = append(out, k)
	}
	sort.Strings(out)
	return out
}

func less(a, b PartitionRef) bool {
	if a.Topic != b.Topic {
		return a.Topic < b.Topic
	}
	return a.Partition < b.Partition
}
