package metastore_test

// Placement by load: new partitions keep their topic spread and go to the
// members holding the fewest, so creating topics does not leave work for
// the rebalance.

import (
	"context"
	"fmt"
	"maps"
	"math/rand"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/debanganthakuria/narad/internal/domain/topic"
	"github.com/debanganthakuria/narad/internal/persistence/metastore"
)

// place runs a Placer over one topic's new partitions and returns their
// owners; held and existing are updated as the store would be.
func place(t *testing.T, ids []string, held map[string]int, existing *[]metastore.Assignment, from, to int) []string {
	t.Helper()
	p := metastore.NewPlacer(aliveMembers(ids...), held)
	p.StartTopic(*existing)
	var owners []string
	for partition := from; partition < to; partition++ {
		owner, ok, deferred := p.Pick(partition, nil, 0)
		if !ok || deferred {
			t.Fatalf("partition %d: ok %v deferred %v", partition, ok, deferred)
		}
		p.Placed(owner)
		held[owner]++
		*existing = append(*existing, metastore.Assignment{Partition: partition, OwnerID: owner})
		owners = append(owners, owner)
	}
	return owners
}

func gap(counts map[string]int, ids []string) int {
	lo, hi := counts[ids[0]], counts[ids[0]]
	for _, id := range ids {
		lo, hi = min(lo, counts[id]), max(hi, counts[id])
	}
	return hi - lo
}

func TestPlacerIsRoundRobinWhenLevel(t *testing.T) {
	ids := []string{"narad-2", "narad-0", "narad-1"} // any input order
	got := place(t, ids, map[string]int{"narad-0": 4, "narad-1": 4, "narad-2": 4}, &[]metastore.Assignment{}, 0, 7)
	want := []string{"narad-0", "narad-1", "narad-2", "narad-0", "narad-1", "narad-2", "narad-0"}
	if !slices.Equal(got, want) {
		t.Fatalf("owners = %v, want %v", got, want)
	}
}

func TestPlacerGivesLeftoversToTheLightestMembers(t *testing.T) {
	ids := []string{"narad-0", "narad-1", "narad-2"}
	held := map[string]int{"narad-0": 5, "narad-1": 4, "narad-2": 4}
	var mine []metastore.Assignment
	place(t, ids, held, &mine, 0, 4)
	if gap(held, ids) > 1 {
		t.Errorf("held = %v, want within 1", held)
	}
	on0 := 0
	for _, a := range mine {
		if a.OwnerID == "narad-0" {
			on0++
		}
	}
	if on0 != 1 {
		t.Errorf("narad-0, the fullest, got %d partitions, want 1", on0)
	}
}

func TestPlacerKeepsATopicSpreadWithAnEmptyMember(t *testing.T) {
	ids := []string{"narad-0", "narad-1", "narad-2", "narad-3"}
	held := map[string]int{"narad-0": 30, "narad-1": 30, "narad-2": 30}
	mine := map[string]int{}
	for _, o := range place(t, ids, held, &[]metastore.Assignment{}, 0, 12) {
		mine[o]++
	}
	if gap(mine, ids) != 0 {
		t.Fatalf("topic per member = %v, want 3 on each", mine)
	}
}

func TestPlacerChildAvoidsTheParentEvenWhenLightest(t *testing.T) {
	p := metastore.NewPlacer(aliveMembers("narad-0", "narad-1", "narad-2"), map[string]int{"narad-1": 9, "narad-2": 8})
	p.StartTopic(nil)
	if owner, ok, deferred := p.Pick(0, map[int]string{0: "narad-0"}, 3); !ok || deferred || owner != "narad-2" {
		t.Fatalf("owner = %q ok %v deferred %v, want narad-2, the lightest besides the parent's", owner, ok, deferred)
	}
}

func TestPlacerSingleAndNoMember(t *testing.T) {
	p := metastore.NewPlacer(aliveMembers("narad-0"), nil)
	p.StartTopic(nil)
	if owner, ok, _ := p.Pick(3, map[int]string{3: "narad-0"}, 6); !ok || owner != "narad-0" {
		t.Errorf("single member: owner %q ok %v, want narad-0", owner, ok)
	}
	if _, ok, _ := p.Pick(-1, nil, 0); ok {
		t.Error("negative partition got an owner")
	}
	p = metastore.NewPlacer(nil, nil)
	p.StartTopic(nil)
	if _, ok, _ := p.Pick(0, nil, 0); ok {
		t.Error("no member, but an owner was picked")
	}
}

// From level, creating an ordinary topic leaves the members and the topic
// level, so it gives the rebalance nothing to do. So does growing it while
// it is the newest. Growing an older one can unlevel the members: its own
// spread comes first.
func TestPlacerKeepsALevelClusterLevel(t *testing.T) {
	for seed := range 400 {
		r := rand.New(rand.NewSource(int64(seed)))
		var ids []string
		for i := range 2 + r.Intn(7) {
			ids = append(ids, fmt.Sprintf("narad-%d", i))
		}
		held := map[string]int{}
		for range 25 {
			var mine []metastore.Assignment
			created := 3 + r.Intn(10)
			for _, step := range [][2]int{{0, created}, {created, created + 1 + r.Intn(4)}} {
				place(t, ids, held, &mine, step[0], step[1])
				counts := map[string]int{}
				for _, a := range mine {
					counts[a.OwnerID]++
				}
				if gap(held, ids) > 1 || gap(counts, ids) > 1 {
					t.Fatalf("seed %d: held %v topic %v, want both within 1", seed, held, counts)
				}
			}
		}
	}
}

func TestPartitionsHeldCountsAMoveAtItsDestination(t *testing.T) {
	ctx := context.Background()
	s := newTestStore(t)
	registerAliveMembers(t, s, "narad-0", "narad-1")
	if err := s.CreateTopic(ctx, topic.Topic{Name: "orders", Partitions: 3}); err != nil {
		t.Fatal(err)
	}
	for p := range 3 {
		if err := s.AssignPartition(ctx, "orders", p, "narad-0"); err != nil {
			t.Fatal(err)
		}
	}
	if err := s.SetAssignmentTarget(ctx, "orders", 1, "narad-1"); err != nil {
		t.Fatal(err)
	}
	held, err := s.PartitionsHeld()
	if err != nil {
		t.Fatal(err)
	}
	if want := map[string]int{"narad-0": 2, "narad-1": 1}; !maps.Equal(held, want) {
		t.Fatalf("held = %v, want %v", held, want)
	}
}

// The creates that gathered an older topic on one node in v3.2.x leave the
// members level, and an increase moves nothing that had an owner.
func TestAssignNewPartitionsPlacesByLoad(t *testing.T) {
	ctx := context.Background()
	s := newTestStore(t)
	ids := []string{"narad-0", "narad-1", "narad-2"}
	registerAliveMembers(t, s, ids...)
	create := func(name string, partitions int) {
		t.Helper()
		if err := s.CreateTopic(ctx, topic.Topic{Name: name, Partitions: partitions}); err != nil {
			t.Fatal(err)
		}
		if err := s.AssignNewPartitions(ctx, name, 0, partitions); err != nil {
			t.Fatal(err)
		}
		if held, err := s.PartitionsHeld(); err != nil || gap(held, ids) > 1 {
			t.Fatalf("after creating %s: held %v err %v, want within 1", name, held, err)
		}
	}
	create("a-old", 12)
	for i := range 10 {
		create(fmt.Sprintf("five-%d", i), 5)
	}
	for i := range 6 {
		create(fmt.Sprintf("four-%d", i), 4)
	}

	before := assignmentsByPartition(t, s, "five-0")
	grown, err := s.GetTopic(ctx, "five-0")
	if err != nil {
		t.Fatal(err)
	}
	grown.Partitions = 7
	if err := s.UpdateTopic(ctx, grown); err != nil {
		t.Fatal(err)
	}
	if err := s.AssignNewPartitions(ctx, "five-0", 5, 7); err != nil {
		t.Fatal(err)
	}
	after := assignmentsByPartition(t, s, "five-0")
	for p, owner := range before {
		if after[p] != owner {
			t.Errorf("five-0/%d moved from %s to %s", p, owner, after[p])
		}
	}
	if held, _ := s.PartitionsHeld(); len(after) != 7 || gap(held, ids) > 1 {
		t.Errorf("after the increase: %d assigned, held %v", len(after), held)
	}
}

// An increase counts where the topic's partitions already are: the new one
// does not join two others on the node that is lightest overall.
func TestAssignNewPartitionsCountsTheTopicsExistingPartitions(t *testing.T) {
	ctx := context.Background()
	s := newTestStore(t)
	registerAliveMembers(t, s, "narad-0", "narad-1", "narad-2")
	for name, owners := range map[string][]string{
		"orders": {"narad-2", "narad-2"},
		"other":  {"narad-0", "narad-0", "narad-0", "narad-1", "narad-1", "narad-1"},
	} {
		if err := s.CreateTopic(ctx, topic.Topic{Name: name, Partitions: max(len(owners), 3)}); err != nil {
			t.Fatal(err)
		}
		for p, owner := range owners {
			if err := s.AssignPartition(ctx, name, p, owner); err != nil {
				t.Fatal(err)
			}
		}
	}
	if err := s.AssignNewPartitions(ctx, "orders", 2, 3); err != nil {
		t.Fatal(err)
	}
	if got := assignmentsByPartition(t, s, "orders")[2]; got != "narad-0" {
		t.Fatalf("orders/2 went to %q, want narad-0: narad-2 holds both others", got)
	}
}

// Creates from several requests at once, each reading the counts the
// others wrote: everything is placed, and level.
func TestConcurrentCreatesStayLevel(t *testing.T) {
	ctx := context.Background()
	s := newTestStore(t)
	ids := []string{"narad-0", "narad-1", "narad-2"}
	registerAliveMembers(t, s, ids...)
	// As in production, where /readyz waits for it: until the latch is set,
	// reads are refused whenever another create's entry is still applying.
	for deadline := time.Now().Add(5 * time.Second); !s.OwnershipViewReady(); time.Sleep(10 * time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatal("timed out waiting for the ownership view")
		}
	}
	var wg sync.WaitGroup
	for i := range 12 {
		wg.Go(func() {
			name := fmt.Sprintf("t%d", i)
			if err := s.CreateTopic(ctx, topic.Topic{Name: name, Partitions: 4}); err != nil {
				t.Error(err)
			} else if err := s.AssignNewPartitions(ctx, name, 0, 4); err != nil {
				t.Error(err)
			}
		})
	}
	wg.Wait()
	held, err := s.PartitionsHeld()
	if total := held["narad-0"] + held["narad-1"] + held["narad-2"]; err != nil || total != 48 || gap(held, ids) > 1 {
		t.Fatalf("held = %v (err %v), want 48 within 1", held, err)
	}
}
