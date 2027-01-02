package metastore

import (
	"encoding/json"
	"fmt"
	"maps"
	"sort"

	bolt "go.etcd.io/bbolt"

	"github.com/debanganthakuria/narad/internal/errs"
)

// Holder is the node the partition counts at: the one it is moving to
// while a move is in flight, its owner otherwise. The rebalance planner
// counts the same way, so a placement and a plan never disagree.
func (a Assignment) Holder() string {
	if a.TargetID != "" {
		return a.TargetID
	}
	return a.OwnerID
}

// PartitionsHeld counts the partitions of every topic per node, each at
// its Holder, in one scan of the local replica. It is gated like
// ListAssignments. A row that does not decode is left out: the counts only
// guide placement, and one bad row must not stop it for every topic.
func (s *Store) PartitionsHeld() (map[string]int, error) {
	if !s.ownershipViewReady() {
		return nil, fmt.Errorf("%w: metastore replica has not caught up with the leader since start; partition ownership unknown", errs.ErrUnavailable)
	}
	s.fsm.mu.RLock()
	defer s.fsm.mu.RUnlock()
	held := map[string]int{}
	err := s.fsm.view(func(tx *bolt.Tx) error {
		return tx.Bucket(bucketAssignments).ForEach(func(_, v []byte) error {
			var a Assignment
			if json.Unmarshal(v, &a) == nil {
				held[a.Holder()]++
			}
			return nil
		})
	})
	if err != nil {
		return nil, err
	}
	return held, nil
}

// Placer picks the owner of partitions that have none. The topic create
// and alter path and the controller's sweep both place through it, so
// their placement cannot diverge.
//
// A partition goes to the member with, in order: not the parent's
// same-index partition (fan-out children), the fewest partitions of its
// own topic, the fewest partitions overall, and the nearest position in
// the round-robin order. Counting the topic first keeps a newly joined,
// empty member from receiving a whole topic; counting all partitions
// second gives a topic's leftover partitions to the lightest members, so
// a create does not leave the cluster for the rebalance to even out.
//
// A Placer is not safe for concurrent use. Its counts are only as current
// as the assignment lock the caller holds makes them.
type Placer struct {
	active []Member       // sorted by ID
	held   map[string]int // partitions per member, all topics
	topic  map[string]int // partitions per member, the topic being placed
}

// NewPlacer returns a Placer over the members that may receive partitions
// (see PlacementMembers) and the partitions each holds now.
func NewPlacer(active []Member, held map[string]int) *Placer {
	p := &Placer{active: append([]Member(nil), active...), held: maps.Clone(held)}
	if p.held == nil {
		p.held = map[string]int{}
	}
	sort.Slice(p.active, func(i, j int) bool { return p.active[i].ID < p.active[j].ID })
	return p
}

// StartTopic begins placing a topic that has these assignments already.
func (p *Placer) StartTopic(existing []Assignment) {
	p.topic = make(map[string]int, len(p.active))
	for _, a := range existing {
		p.topic[a.Holder()]++
	}
}

// Pick chooses the member for a partition and changes nothing; call
// Placed once the assignment is written. ok is false when no member can
// take partitions.
//
// parentHolders and parentPartitions describe the parent of a fan-out
// child; parentPartitions 0 means no constraint. A partition beyond the
// parent's range has no counterpart to avoid. One whose counterpart has no
// owner yet is deferred: placing it now would be a guess that could put
// both copies on one node, and the controller's sweep retries within
// seconds. With a single member the copies share it, because that still
// beats an unassigned partition.
func (p *Placer) Pick(partition int, parentHolders map[int]string, parentPartitions int) (owner string, ok, deferred bool) {
	if len(p.active) == 0 || partition < 0 {
		return "", false, false
	}
	avoid := ""
	if partition < parentPartitions {
		if avoid = parentHolders[partition]; avoid == "" {
			return "", false, true
		}
	}
	best := p.active[partition%len(p.active)].ID
	for i := 1; i < len(p.active); i++ {
		if id := p.active[(partition+i)%len(p.active)].ID; p.better(id, best, avoid) {
			best = id
		}
	}
	return best, true, false
}

// better reports whether a is a strictly better owner than b.
func (p *Placer) better(a, b, avoid string) bool {
	if (a == avoid) != (b == avoid) {
		return b == avoid
	}
	if p.topic[a] != p.topic[b] {
		return p.topic[a] < p.topic[b]
	}
	return p.held[a] < p.held[b]
}

// Placed records that owner received a partition of the current topic.
func (p *Placer) Placed(owner string) {
	p.topic[owner]++
	p.held[owner]++
}
