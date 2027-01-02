package controller

// The rebalance wiring turns the pure planner into desired state: on the
// leader it barriers, reads placement, and writes Assignment.TargetID for
// the partitions that should move — bounded by MaxInFlightMoves, skipping
// partitions already in-flight, honoring anti-affinity, and leaving
// dead-owner partitions put. These tests pin that translation.

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil"

	"github.com/debanganthakuria/narad/internal/domain/topic"
	"github.com/debanganthakuria/narad/internal/persistence/metastore"
)

func targetsSet(store *fakeControllerStore) int {
	n := 0
	for _, parts := range store.targets {
		for _, tgt := range parts {
			if tgt != "" {
				n++
			}
		}
	}
	return n
}

// A new empty node joins three balanced nodes; the leader sets targets to
// move partitions onto it, bounded by the in-flight cap.
func TestRebalanceTargetsNewNode(t *testing.T) {
	store := newFakeControllerStore("a", "b", "c", "d")
	store.topics = []topic.Topic{{Name: "orders", Partitions: 12}}
	store.assignments["orders"] = map[int]string{}
	for p := range 12 {
		store.assignments["orders"][p] = []string{"a", "b", "c"}[p%3] // 4 each, d empty
	}
	c := &Controller{store: store, cfg: Config{MaxInFlightMoves: 8}.withDefaults()}

	c.reconcileRebalance(context.Background())

	// 12 over 4 = 3 each ⇒ 3 partitions should move to d, all under the cap.
	if got := targetsSet(store); got != 3 {
		t.Fatalf("targets set = %d, want 3 (one off each of a,b,c)", got)
	}
	for _, entry := range store.targetLog {
		if entry[len(entry)-1] != 'd' {
			t.Fatalf("target %q should point at the new node d", entry)
		}
	}
}

// The in-flight cap bounds how many targets a single pass sets; already
// in-flight moves count against the budget.
func TestRebalanceRespectsInFlightCap(t *testing.T) {
	store := newFakeControllerStore("a", "b")
	store.topics = []topic.Topic{{Name: "orders", Partitions: 10}}
	store.assignments["orders"] = map[int]string{}
	for p := range 10 {
		store.assignments["orders"][p] = "a" // all on a; b empty
	}
	c := &Controller{store: store, cfg: Config{MaxInFlightMoves: 3}.withDefaults()}

	c.reconcileRebalance(context.Background())
	// 10 over 2 = 5 each ⇒ 5 want to move, but the cap allows only 3 per pass.
	if got := targetsSet(store); got != 3 {
		t.Fatalf("targets set = %d, want 3 (capped)", got)
	}

	// A second pass with 3 already in-flight is at the cap: no new targets.
	before := len(store.targetLog)
	c.reconcileRebalance(context.Background())
	if len(store.targetLog) != before {
		t.Fatalf("pass at the cap set %d more targets, want 0", len(store.targetLog)-before)
	}
}

// A partition already in-flight is never re-targeted, and the planner counts
// it at its destination so the cluster still balances.
func TestRebalanceDoesNotRetargetInFlight(t *testing.T) {
	store := newFakeControllerStore("a", "b", "c")
	store.topics = []topic.Topic{{Name: "orders", Partitions: 9}}
	store.assignments["orders"] = map[int]string{}
	for p := range 9 {
		store.assignments["orders"][p] = "a"
	}
	// Partition 0 is already moving a→c.
	store.targets["orders"] = map[int]string{0: "c"}
	c := &Controller{store: store, cfg: Config{MaxInFlightMoves: 8}.withDefaults()}

	c.reconcileRebalance(context.Background())

	if got := store.targets["orders"][0]; got != "c" {
		t.Fatalf("in-flight partition 0 retargeted to %q, want c untouched", got)
	}
	// 9 over 3 = 3 each. c already gets 1 (in-flight). Fresh targets should
	// bring b to 3 and c to 3 without touching partition 0: 5 more moves,
	// capped at 8 so all 5 land.
	if fresh := len(store.targetLog); fresh != 5 {
		t.Fatalf("fresh targets = %d, want 5 (3 to b, 2 to c; partition 0 already in-flight)", fresh)
	}
}

// Anti-affinity: a fan-out child partition must not be targeted onto the node
// that owns its parent's same-index partition when a balanced alternative
// exists.
func TestRebalanceHonorsAntiAffinity(t *testing.T) {
	store := newFakeControllerStore("a", "b", "c")
	// Parent balanced across a,b,c. Child all piled on a; must spread to b,c
	// but partition p must avoid the parent's owner of p.
	store.topics = []topic.Topic{
		{Name: "orders", Partitions: 3, Role: topic.RoleParent, Children: []string{"replica"}},
		{Name: "replica", Partitions: 3, Parent: "orders", Role: topic.RoleChild},
	}
	store.assignments["orders"] = map[int]string{0: "a", 1: "b", 2: "c"}
	store.assignments["replica"] = map[int]string{0: "a", 1: "a", 2: "a"}
	c := &Controller{store: store, cfg: Config{MaxInFlightMoves: 8}.withDefaults()}

	c.reconcileRebalance(context.Background())

	// Each child partition p ends up (owner or target) on a node != parent[p].
	parent := store.assignments["orders"]
	for p := range 3 {
		holder := store.assignments["replica"][p]
		if tgt := store.targets["replica"][p]; tgt != "" {
			holder = tgt
		}
		if holder == parent[p] {
			t.Fatalf("child partition %d colocated with parent on %q", p, holder)
		}
	}
}

// Three topics on three nodes and an empty fourth: each topic gives the
// new node its share, so none is gathered there.
func TestRebalanceKeepsTopicsSpreadOnJoin(t *testing.T) {
	store := newFakeControllerStore("a", "b", "c", "d")
	for _, name := range []string{"audit", "orders", "refunds"} {
		store.topics = append(store.topics, topic.Topic{Name: name, Partitions: 12})
		store.assignments[name] = map[int]string{}
		for p := range 12 {
			store.assignments[name][p] = []string{"a", "b", "c"}[p%3]
		}
	}
	c := &Controller{store: store, cfg: Config{MaxInFlightMoves: 9}.withDefaults()}

	c.reconcileRebalance(context.Background())

	for _, tp := range store.topics {
		if got := len(store.targets[tp.Name]); got != 3 {
			t.Errorf("%s: %d partitions sent to the new node, want 3 (targets %v)", tp.Name, got, store.targetLog)
		}
	}
}

// A move in flight counts at its destination for its twin too. Both other
// nodes have one slot left, so only the twin keeps replica/0 off b.
func TestRebalanceSeesAParentInFlight(t *testing.T) {
	store := newFakeControllerStore("a", "b", "c")
	store.members[0].Draining = true
	store.topics = []topic.Topic{{Name: "orders", Partitions: 1}, {Name: "replica", Partitions: 1, Parent: "orders"}, {Name: "x", Partitions: 2}}
	store.assignments["orders"] = map[int]string{0: "a"}
	store.assignments["replica"] = map[int]string{0: "a"}
	store.assignments["x"] = map[int]string{0: "c", 1: "a"}
	store.targets["orders"] = map[int]string{0: "b"}
	c := &Controller{store: store, cfg: Config{MaxInFlightMoves: 8}.withDefaults()}

	c.reconcileRebalance(context.Background())

	if got := store.targets["replica"][0]; got != "c" {
		t.Fatalf("replica/0 sent to %q, want c: orders/0 is moving to b", got)
	}
}

// A refused target does not stop the pass, and the next pass retries it.
func TestRebalanceContinuesWhenATargetIsRefused(t *testing.T) {
	store := newFakeControllerStore("a", "b")
	store.topics = []topic.Topic{{Name: "orders", Partitions: 6}}
	store.assignments["orders"] = map[int]string{0: "a", 1: "a", 2: "a", 3: "a", 4: "a", 5: "a"}
	store.refuseTarget = "orders/0"
	c := &Controller{store: store, cfg: Config{MaxInFlightMoves: 8}.withDefaults()}

	c.reconcileRebalance(context.Background())
	if got := targetsSet(store); got != 2 {
		t.Fatalf("targets set = %d, want the 2 that were not refused (%v)", got, store.targetLog)
	}
	store.refuseTarget = ""
	c.reconcileRebalance(context.Background())
	if got := targetsSet(store); got != 3 {
		t.Fatalf("targets set = %d after the retry, want 3 (%v)", got, store.targetLog)
	}
}

// Twins follow partition indexes both topics have.
func TestTwinsOf(t *testing.T) {
	twins := twinsOf(map[string]topic.Topic{
		"orders": {Name: "orders", Partitions: 3},
		"narrow": {Name: "narrow", Partitions: 2, Parent: "orders"},
		"wide":   {Name: "wide", Partitions: 5, Parent: "orders"},
		"alone":  {Name: "alone", Partitions: 3},
		"orphan": {Name: "orphan", Partitions: 3, Parent: "deleted"},
	})
	for _, tt := range []struct {
		ref  PartitionRef
		want int
	}{
		{PartitionRef{"orders", 0}, 2},
		{PartitionRef{"orders", 2}, 1},
		{PartitionRef{"wide", 2}, 1},
		{PartitionRef{"wide", 4}, 0},
		{PartitionRef{"alone", 0}, 0},
		{PartitionRef{"orphan", 0}, 0},
	} {
		if got := twins(tt.ref); len(got) != tt.want {
			t.Errorf("twins of %v = %v, want %d", tt.ref, got, tt.want)
		}
	}
}

// A partition whose owner is dead is stuck (its data lives only there) and
// must not be moved, nor counted as a receiver candidate.
func TestRebalanceLeavesDeadOwnerPartitionsPut(t *testing.T) {
	store := newFakeControllerStore("a", "b")
	store.members = append(store.members, deadMember("c"))
	store.topics = []topic.Topic{{Name: "orders", Partitions: 4}}
	store.assignments["orders"] = map[int]string{0: "a", 1: "a", 2: "c", 3: "c"} // c is dead
	c := &Controller{store: store, cfg: Config{MaxInFlightMoves: 8}.withDefaults()}

	c.reconcileRebalance(context.Background())

	// c's partitions (2,3) must not be targeted anywhere.
	for _, p := range []int{2, 3} {
		if tgt := store.targets["orders"][p]; tgt != "" {
			t.Fatalf("dead-owner partition %d targeted to %q, want left put", p, tgt)
		}
	}
}

// A draining node sheds every partition it owns onto the other live nodes,
// even when those nodes are already balanced among themselves.
func TestRebalanceDrainsDrainingNode(t *testing.T) {
	store := newFakeControllerStore("a", "b")
	store.members = append(store.members, drainingMember("c"))
	store.topics = []topic.Topic{{Name: "orders", Partitions: 6}}
	// c owns 4, a and b own 1 each: without draining this looks balanced-ish,
	// but c must be emptied.
	store.assignments["orders"] = map[int]string{0: "a", 1: "b", 2: "c", 3: "c", 4: "c", 5: "c"}
	c := &Controller{store: store, cfg: Config{MaxInFlightMoves: 8}.withDefaults()}

	c.reconcileRebalance(context.Background())

	// Every one of c's four partitions is targeted away, onto a or b.
	for _, p := range []int{2, 3, 4, 5} {
		tgt := store.targets["orders"][p]
		if tgt == "" {
			t.Fatalf("draining node's partition %d not targeted away", p)
		}
		if tgt == "c" {
			t.Fatalf("partition %d targeted back onto the draining node", p)
		}
	}
	// Nothing is ever targeted ONTO c.
	for _, entry := range store.targetLog {
		if entry[len(entry)-1] == 'c' {
			t.Fatalf("target %q points at the draining node c", entry)
		}
	}
}

// A barrier failure aborts the pass without touching desired state.
func TestRebalanceSkipsOnBarrierFailure(t *testing.T) {
	store := newFakeControllerStore("a", "b", "c")
	store.barrierErr = errors.New("not leader yet")
	store.topics = []topic.Topic{{Name: "orders", Partitions: 6}}
	store.assignments["orders"] = map[int]string{0: "a", 1: "a", 2: "a", 3: "a", 4: "a", 5: "a"}
	c := &Controller{store: store, cfg: Config{MaxInFlightMoves: 8}.withDefaults()}

	c.reconcileRebalance(context.Background())
	if got := targetsSet(store); got != 0 {
		t.Fatalf("set %d targets despite a barrier failure, want 0", got)
	}
}

func deadMember(id string) metastore.Member {
	return metastore.Member{ID: id, Status: metastore.MemberDead}
}

func drainingMember(id string) metastore.Member {
	return metastore.Member{ID: id, Status: metastore.MemberAlive, Draining: true}
}

// A move whose target node died and stayed dead can never complete: only
// the destination aborts a move, and a dead destination cannot. Left
// alone, such moves pin the in-flight budget forever and stop every later
// rebalance and decommission. The controller must clear the target once
// the node has been dead past DeadTargetAbortAfter (or is gone from the
// membership / voter set), and must leave a briefly dead or live target
// alone so a restarting pod can finish its copy.
func TestRebalanceAbortsDeadTargetMoves(t *testing.T) {
	store := newFakeControllerStore("a", "b")
	longDead := deadMember("dead-long")
	longDead.LastHeartbeat = time.Now().Add(-10 * time.Minute).Unix()
	justDead := deadMember("dead-recent")
	justDead.LastHeartbeat = time.Now().Add(-10 * time.Second).Unix()
	removed := drainingMember("removed") // decommissioned: drained and out of the voter set
	store.members = append(store.members, longDead, justDead, removed)
	store.voters = []string{"a", "b", "dead-long", "dead-recent"} // "removed" is out of Raft
	store.topics = []topic.Topic{{Name: "orders", Partitions: 5}}
	store.assignments["orders"] = map[int]string{0: "a", 1: "a", 2: "a", 3: "a", 4: "a"}
	store.targets["orders"] = map[int]string{
		0: "dead-long",   // dead past the bound: abort
		1: "dead-recent", // dead, but recently: keep (pod may restart)
		2: "b",           // alive: keep
		3: "vanished",    // not a member at all: abort
		4: "removed",     // out of the voter set while draining: abort
	}
	c := &Controller{store: store, cfg: Config{MaxInFlightMoves: 8, DeadTargetAbortAfter: time.Minute}.withDefaults()}

	c.reconcileRebalance(context.Background())

	for _, p := range []int{0, 3, 4} {
		if tgt := store.targets["orders"][p]; tgt != "" {
			t.Fatalf("partition %d still targeted at %q; a move to a gone node must be aborted", p, tgt)
		}
	}
	if tgt := store.targets["orders"][1]; tgt != "dead-recent" {
		t.Fatalf("partition 1 target = %q, want the recently dead target kept", tgt)
	}
	if tgt := store.targets["orders"][2]; tgt != "b" {
		t.Fatalf("partition 2 target = %q, want the live target kept", tgt)
	}
}

// Aborting dead-target moves frees the budget in the same pass: with the
// cap otherwise saturated by moves to a long-dead node, fresh moves are
// planned right away instead of waiting a tick.
func TestRebalanceDeadTargetAbortFreesBudgetSamePass(t *testing.T) {
	store := newFakeControllerStore("a", "b")
	longDead := deadMember("dead-long")
	longDead.LastHeartbeat = time.Now().Add(-10 * time.Minute).Unix()
	store.members = append(store.members, longDead)
	store.topics = []topic.Topic{{Name: "orders", Partitions: 6}}
	store.assignments["orders"] = map[int]string{0: "a", 1: "a", 2: "a", 3: "a", 4: "a", 5: "a"}
	store.targets["orders"] = map[int]string{0: "dead-long", 1: "dead-long"} // saturate a cap of 2
	c := &Controller{store: store, cfg: Config{MaxInFlightMoves: 2, DeadTargetAbortAfter: time.Minute}.withDefaults()}

	c.reconcileRebalance(context.Background())

	live := 0
	for _, tgt := range store.targets["orders"] {
		if tgt == "dead-long" {
			t.Fatal("a move to the long-dead node survived the pass")
		}
		if tgt == "b" {
			live++
		}
	}
	if live != 2 {
		t.Fatalf("fresh moves to b = %d, want 2 (the budget freed by the aborts, used in the same pass)", live)
	}
}

// A move to a staged Raft non-voter (a node that joined and is not yet
// promoted) is a move to a node still in the Raft configuration: a brief
// dead mark (a pod restart) leaves it alone, as for a voter, instead of
// treating the node as decommissioned.
func TestRebalanceKeepsAMoveToARecentlyDeadNonvoter(t *testing.T) {
	store := newFakeControllerStore("a", "b")
	staged := deadMember("staged")
	staged.LastHeartbeat = time.Now().Add(-10 * time.Second).Unix()
	store.members = append(store.members, staged)
	store.voters = []string{"a", "b"}
	store.nonvoters = []string{"staged"}
	store.topics = []topic.Topic{{Name: "orders", Partitions: 1}}
	store.assignments["orders"] = map[int]string{0: "a"}
	store.targets["orders"] = map[int]string{0: "staged"}
	c := &Controller{store: store, cfg: Config{MaxInFlightMoves: 8, DeadTargetAbortAfter: time.Minute}.withDefaults()}

	c.reconcileRebalance(context.Background())

	if tgt := store.targets["orders"][0]; tgt != "staged" {
		t.Fatalf("partition 0 target = %q, want the move to the briefly dead non-voter kept", tgt)
	}
}

// A move aimed at a member whose (inherited) stamp is old is not aborted
// right after an election: the dead-target bound runs on the new
// leader's own clock.
func TestDeadTargetAbortWaitsOutTheElectionGrace(t *testing.T) {
	clk := newTestClock()
	store := newFakeControllerStore("a", "b")
	dst := deadMember("dst")
	dst.LastHeartbeat = clk.now().Add(-10 * time.Minute).Unix()
	store.members = append(store.members, dst)
	store.topics = []topic.Topic{{Name: "orders", Partitions: 2}}
	store.assignments["orders"] = map[int]string{0: "a", 1: "b"}
	store.targets["orders"] = map[int]string{0: "dst"}
	c := &Controller{store: store, now: clk.now, cfg: Config{MaxInFlightMoves: 8, DeadTargetAbortAfter: 2 * time.Minute}.withDefaults()}
	ctx := withTerm(context.Background(), newLeaderTerm(clk.now()))

	c.reconcileRebalance(ctx)
	if got := store.targets["orders"][0]; got != "dst" {
		t.Fatalf("target = %q right after the election, want the move to dst kept until the bound passes on this leader's clock", got)
	}
	clk.advance(2*time.Minute + time.Second)
	c.reconcileRebalance(ctx)
	if got := store.targets["orders"][0]; got == "dst" {
		t.Fatal("the move to dst survived the dead-target bound on the leader's clock")
	}
}

// The leader counts in-flight moves stuck on a dead source and says so
// once per term at error.
func TestControllerReportsMovesBlockedOnADeadSource(t *testing.T) {
	store := newFakeControllerStore("a", "b", "c")
	store.members[0].Status = metastore.MemberDead // a: the source of two moves
	store.topics = []topic.Topic{{Name: "orders", Partitions: 3}}
	store.assignments["orders"] = map[int]string{0: "a", 1: "a", 2: "b"}
	store.targets["orders"] = map[int]string{0: "b", 1: "c"}
	log, logs := newLogBuffer()
	c := &Controller{store: store, cfg: Config{MaxInFlightMoves: 8, Logger: log}.withDefaults()}

	for range 3 {
		c.reconcileRebalance(context.Background())
	}

	if got := c.BlockedMoves()[MoveBlockedSourceDead]; got != 2 {
		t.Fatalf("BlockedMoves()[source_dead] = %d, want 2 (%v)", got, c.BlockedMoves())
	}
	if n := len(logs.lines("level=ERROR", "move blocked", "reason=source_dead")); n != 2 {
		t.Fatalf("logged %d blocked moves at error over 3 passes, want 2 (once each):\n%s", n, logs)
	}
	store.members[0].Status = metastore.MemberAlive
	c.reconcileRebalance(context.Background())
	if got := c.BlockedMoves()[MoveBlockedSourceDead]; got != 0 {
		t.Fatalf("BlockedMoves()[source_dead] = %d once the source is back, want 0", got)
	}
}

// narad_colocated_child_partitions counts the child partitions sharing a
// node with the parent's same-index partition. It only reports.
func TestColocatedChildPartitionsGauge(t *testing.T) {
	store := newFakeControllerStore("a", "b")
	store.topics = []topic.Topic{{Name: "orders", Partitions: 2}, {Name: "orders-copy", Partitions: 3, Parent: "orders"}}
	store.assignments["orders"] = map[int]string{0: "a", 1: "b"}
	store.assignments["orders-copy"] = map[int]string{0: "a", 1: "a", 2: "b"} // p0 shares a; p2 has no parent twin
	reg := prometheus.NewRegistry()
	c := &Controller{store: store, cfg: Config{MaxInFlightMoves: 8}.withDefaults(), m: newMetrics(reg)}

	c.reconcileRebalance(context.Background())

	if got := testutil.ToFloat64(c.m.colocated); got != 1 {
		t.Fatalf("narad_colocated_child_partitions = %v, want 1", got)
	}
}
