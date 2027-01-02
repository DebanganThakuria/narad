package controller

// Which partitions the planner picks. Counts alone are not enough: a plan
// that evens out the nodes can still gather one topic on one node, or put
// a fan-out child on its parent's node. Small layouts pin each rule, and
// random clusters compare the planner with the one of v3.2.x.

import (
	"fmt"
	"math/rand"
	"slices"
	"sort"
	"testing"

	"github.com/debanganthakuria/narad/internal/domain/topic"
)

// layout is a cluster placement the planner can be run against.
type layout struct {
	nodes   []string // receivers
	topics  map[string]topic.Topic
	owners  map[string]map[int]string
	targets map[PartitionRef]string // in flight
}

func newLayout(nodes ...string) *layout {
	return &layout{nodes: nodes, topics: map[string]topic.Topic{}, owners: map[string]map[int]string{}, targets: map[PartitionRef]string{}}
}

// add places a topic: owners[p] owns partition p.
func (l *layout) add(name, parent string, owners ...string) {
	l.topics[name] = topic.Topic{Name: name, Partitions: len(owners), Parent: parent}
	l.owners[name] = map[int]string{}
	for p, o := range owners {
		l.owners[name][p] = o
	}
}

func (l *layout) clone() *layout {
	c := newLayout(slices.Clone(l.nodes)...)
	for name, t := range l.topics {
		c.topics[name] = t
		c.owners[name] = map[int]string{}
		for p, o := range l.owners[name] {
			c.owners[name][p] = o
		}
	}
	for ref, n := range l.targets {
		c.targets[ref] = n
	}
	return c
}

func (l *layout) input(limit int) PlanInput {
	in := PlanInput{Load: map[string]int{}, Movable: map[string][]PartitionRef{}, Receivers: l.nodes, Limit: limit, Holders: map[string]map[int]string{}}
	for _, n := range l.nodes {
		in.Load[n] = 0
	}
	for name, owners := range l.owners {
		in.Holders[name] = map[int]string{}
		for p, o := range owners {
			ref := PartitionRef{Topic: name, Partition: p}
			if target := l.targets[ref]; target != "" {
				in.Load[target]++
				in.Holders[name][p] = target
				continue
			}
			in.Load[o]++
			in.Movable[o] = append(in.Movable[o], ref)
			in.Holders[name][p] = o
		}
	}
	in.Twins = twinsOf(l.topics)
	return in
}

func (l *layout) inputV32() planInputV32 {
	in := l.input(0)
	return planInputV32{Load: in.Load, Movable: in.Movable, Receivers: in.Receivers, Avoid: func(m RebalanceMove) bool {
		parent := l.topics[m.Partition.Topic].Parent
		return parent != "" && l.owners[parent][m.Partition.Partition] == m.To
	}}
}

func (l *layout) finish(moves []RebalanceMove) {
	for _, m := range moves {
		l.owners[m.Partition.Topic][m.Partition.Partition] = m.To
	}
}

func (l *layout) load() map[string]int { return l.input(0).Load }

// pairs counts child partitions on the node of their parent partition.
func (l *layout) pairs() int {
	n := 0
	for name, t := range l.topics {
		for p, o := range l.owners[name] {
			if t.Parent != "" && l.owners[t.Parent][p] == o {
				n++
			}
		}
	}
	return n
}

func (l *layout) topicCounts(name string) []int {
	counts := map[string]int{}
	for _, o := range l.owners[name] {
		counts[o]++
	}
	return countsOf(counts, l.nodes)
}

// uneven counts topics whose partitions are not within one per node.
func (l *layout) uneven() int {
	n := 0
	for name := range l.topics {
		if spread(l.topicCounts(name)) > 1 {
			n++
		}
	}
	return n
}

// settle runs passes of 8 moves until the planner in turn has none, and
// returns the moves made. planner is "new", "v32" or "turns".
func (l *layout) settle(t testing.TB, planner string) int {
	t.Helper()
	total := 0
	for pass := range 5000 {
		var moves []RebalanceMove
		if planner == "v32" || (planner == "turns" && pass%2 == 0) {
			moves = planRebalanceV32(l.inputV32())
			moves = moves[:min(len(moves), 8)]
		} else {
			moves = PlanRebalance(l.input(8))
		}
		if len(moves) == 0 {
			return total
		}
		l.finish(moves)
		total += len(moves)
	}
	t.Fatalf("planner %q never settles", planner)
	return 0
}

// randomLayout is a balanced cluster with topics of 3 to 12 partitions,
// half of them fan-out children placed away from their parent.
func randomLayout(r *rand.Rand) *layout {
	l := newLayout()
	for i := range 3 + r.Intn(4) {
		l.nodes = append(l.nodes, fmt.Sprintf("narad-%d", i))
	}
	load := map[string]int{}
	var parents []string
	for range 15 {
		name, parent, partitions := fmt.Sprintf("t%05d", r.Intn(100000)), "", 3+r.Intn(10)
		if _, dup := l.topics[name]; dup {
			continue
		}
		if len(parents) > 0 && r.Intn(2) == 0 {
			parent = parents[r.Intn(len(parents))]
			partitions = l.topics[parent].Partitions
		} else {
			parents = append(parents, name)
		}
		mine := map[string]int{}
		owners := make([]string, partitions)
		for p := range owners {
			best := ""
			for _, n := range l.nodes {
				if parent != "" && l.owners[parent][p] == n {
					continue
				}
				if best == "" || mine[n] < mine[best] || (mine[n] == mine[best] && load[n] < load[best]) {
					best = n
				}
			}
			owners[p] = best
			mine[best]++
			load[best]++
		}
		l.add(name, parent, owners...)
	}
	return l
}

func roundRobin(partitions int, nodes ...string) []string {
	out := make([]string, partitions)
	for p := range out {
		out[p] = nodes[p%len(nodes)]
	}
	return out
}

func TestPlanKeepsATopicSpreadOnJoin(t *testing.T) {
	l := newLayout("n0", "n1", "n2", "n3")
	for _, name := range []string{"a", "b", "c"} {
		l.add(name, "", roundRobin(12, "n0", "n1", "n2")...)
	}
	moves := PlanRebalance(l.input(0))
	if len(moves) != 9 {
		t.Fatalf("moves = %d, want 9", len(moves))
	}
	l.finish(moves)
	for name := range l.topics {
		if got := l.topicCounts(name); !slices.Equal(got, []int{3, 3, 3, 3}) {
			t.Errorf("topic %s per node = %v, want 3 on each", name, got)
		}
	}
}

// The topic that caused the imbalance moves, not the one first by name.
func TestPlanMovesTheNewTopicNotTheOld(t *testing.T) {
	l := newLayout("n0", "n1", "n2")
	l.add("a-old", "", roundRobin(12, "n0", "n1", "n2")...)
	l.add("z-new", "", "n0", "n0", "n0", "n1", "n2")
	moves := PlanRebalance(l.input(0))
	if len(moves) != 1 || moves[0].Partition.Topic != "z-new" || moves[0].From != "n0" {
		t.Fatalf("moves = %v, want one move of z-new off n0", moves)
	}
}

func TestPlanParentAvoidsItsChild(t *testing.T) {
	l := newLayout("n0", "n1", "n2")
	l.add("p", "", "n0")
	l.add("p-copy", "p", "n1")
	l.add("x", "", "n0", "n0", "n0")
	l.add("y", "", "n2")
	l.finish(PlanRebalance(l.input(0)))
	if got := l.pairs(); got != 0 {
		t.Fatalf("parent and child share a node after the plan: %v", l.owners)
	}
	if s := spread(countsOf(l.load(), l.nodes)); s > 0 {
		t.Fatalf("counts = %v, want 2 on each", l.load())
	}
}

// Parent and child shed in one plan must not meet on the new node.
func TestPlanMovesTwinsApart(t *testing.T) {
	l := newLayout("n0", "n1", "n2")
	l.add("p", "", "n0", "n0", "n0")
	l.add("p-copy", "p", "n1", "n1", "n1")
	moves := PlanRebalance(l.input(0))
	if len(moves) != 2 {
		t.Fatalf("moves = %v, want 2", moves)
	}
	l.finish(moves)
	if got := l.pairs(); got != 0 {
		t.Fatalf("parent and child share a node after the plan: %v", moves)
	}
}

// A twin counts where it is going, not where it still is. Both nodes have
// one slot left, so only the twin keeps p-copy off n1.
func TestPlanSeesTwinInFlight(t *testing.T) {
	l := newLayout("n1", "n2") // n0 drains
	l.add("p", "", "n0")
	l.targets[PartitionRef{Topic: "p", Partition: 0}] = "n1"
	l.add("p-copy", "p", "n0")
	l.add("x", "", "n2")
	l.add("y", "", "n0")
	moves := PlanRebalance(l.input(0))
	if len(moves) != 2 || moves[0].Partition.Topic != "p-copy" || moves[0].To != "n2" {
		t.Fatalf("moves = %v, want p-copy/0 to n2 first, away from where p/0 is going", moves)
	}
}

// A twin on a dead node (neither live nor a receiver) is no obstacle.
func TestPlanIgnoresATwinOnAnUnknownNode(t *testing.T) {
	l := newLayout("n0", "n1")
	l.add("p-copy", "p", "n0", "n0")
	in := l.input(0)
	in.Holders["p"] = map[int]string{0: "gone", 1: "gone"}
	if moves := PlanRebalance(in); len(moves) != 1 {
		t.Fatalf("moves = %v, want 1", moves)
	}
}

func TestPlanLimit(t *testing.T) {
	for seed := range 50 {
		l := randomLayout(rand.New(rand.NewSource(int64(seed))))
		l.nodes = append(l.nodes, "narad-9")
		full := PlanRebalance(l.input(0))
		for _, limit := range []int{1, 3, 8} {
			got := PlanRebalance(l.input(limit))
			if want := full[:min(limit, len(full))]; !slices.Equal(got, want) {
				t.Fatalf("seed %d limit %d: %v, want the first moves of the full plan %v", seed, limit, got, want)
			}
		}
	}
}

func TestPlanDoesNotModifyItsInput(t *testing.T) {
	l := randomLayout(rand.New(rand.NewSource(1)))
	l.nodes = append(l.nodes, "narad-9")
	in := l.input(0)
	before := fmt.Sprint(in.Load, in.Movable, in.Receivers, in.Holders)
	PlanRebalance(in)
	if after := fmt.Sprint(in.Load, in.Movable, in.Receivers, in.Holders); after != before {
		t.Fatal("PlanRebalance changed its input")
	}
}

// Same cost as v3.2.x and the same final node counts, with better choices;
// and when leaders of both versions take turns the cluster still settles,
// in the same number of moves, where neither wants another.
func TestPlanAgainstV32OnRandomClusters(t *testing.T) {
	for _, event := range []string{"join", "drain"} {
		t.Run(event, func(t *testing.T) {
			pairs, uneven := map[string]int{}, map[string]int{}
			for seed := range 500 {
				base := randomLayout(rand.New(rand.NewSource(int64(seed))))
				if event == "join" {
					base.nodes = append(base.nodes, "narad-9")
				} else {
					base.nodes = base.nodes[:len(base.nodes)-1]
				}
				moves, counts := map[string]int{}, map[string][]int{}
				for _, planner := range []string{"v32", "new", "turns"} {
					l := base.clone()
					moves[planner] = l.settle(t, planner)
					counts[planner] = countsOf(l.load(), l.nodes)
					sort.Ints(counts[planner])
					pairs[planner] += l.pairs()
					uneven[planner] += l.uneven()
					if spread(counts[planner]) > 1 {
						t.Fatalf("seed %d %s: counts %v", seed, planner, counts[planner])
					}
					if n := len(PlanRebalance(l.input(0))) + len(planRebalanceV32(l.inputV32())); n != 0 {
						t.Fatalf("seed %d %s: %d more moves wanted after settling", seed, planner, n)
					}
				}
				for _, planner := range []string{"new", "turns"} {
					if moves[planner] != moves["v32"] || !slices.Equal(counts[planner], counts["v32"]) {
						t.Fatalf("seed %d %s: %d moves to %v; v3.2.x makes %d to %v",
							seed, planner, moves[planner], counts[planner], moves["v32"], counts["v32"])
					}
				}
			}
			t.Logf("pairs %v, uneven topics %v", pairs, uneven)
			if pairs["new"]*2 > pairs["v32"] || uneven["new"]*3 > uneven["v32"]*2 {
				t.Errorf("pairs %v, uneven topics %v: want at most half the pairs and two thirds of the uneven topics of v3.2.x", pairs, uneven)
			}
		})
	}
}

// A parent with many children: balanced, and no worse than v3.2.x.
func TestPlanManyChildren(t *testing.T) {
	nodes := []string{"narad-0", "narad-1", "narad-2", "narad-3", "narad-4"}
	base := newLayout(nodes...)
	base.add("p", "", roundRobin(12, nodes...)...)
	for i := range 100 {
		shift := 1 + i%4
		base.add(fmt.Sprintf("p-c%03d", i), "p", roundRobin(12, append(slices.Clone(nodes[shift:]), nodes[:shift]...)...)...)
	}
	base.settle(t, "new")
	base.nodes = append(base.nodes, "narad-5")
	old, now := base.clone(), base.clone()
	oldMoves, nowMoves := old.settle(t, "v32"), now.settle(t, "new")
	t.Logf("moves %d, pairs: v3.2.x %d, now %d", nowMoves, old.pairs(), now.pairs())
	if oldMoves != nowMoves || now.pairs() > old.pairs() {
		t.Fatalf("moves %d pairs %d, v3.2.x makes %d moves and leaves %d pairs", nowMoves, now.pairs(), oldMoves, old.pairs())
	}
}

func BenchmarkPlanRebalance(b *testing.B) {
	for _, topics := range []int{500, 5000} {
		l := newLayout("narad-0", "narad-1", "narad-2", "narad-3", "narad-4")
		for i := range topics {
			parent, shift := "", 0
			if i%2 == 1 {
				parent, shift = fmt.Sprintf("t%05d", i-1), 1
			}
			l.add(fmt.Sprintf("t%05d", i), parent, roundRobin(12, append(slices.Clone(l.nodes[shift:]), l.nodes[:shift]...)...)...)
		}
		l.nodes = append(l.nodes, "narad-5")
		in := l.input(8)
		b.Run(fmt.Sprintf("partitions=%d", topics*12), func(b *testing.B) {
			b.ReportAllocs()
			for b.Loop() {
				PlanRebalance(in)
			}
		})
	}
}
