package controller

import "sort"

// planInputV32 is the planner input of v3.2.x.
type planInputV32 struct {
	Load      map[string]int
	Movable   map[string][]PartitionRef
	Receivers []string
	Avoid     func(RebalanceMove) bool
}

// planRebalanceV32 is the planner of v3.2.x, kept verbatim as the
// reference a new planner must match in move count and final node counts,
// and take turns with during a rolling upgrade. It returns the minimal moves that balance owned partition
// count across the receivers. Empty when already balanced or when no
// receiver can take work.
func planRebalanceV32(in planInputV32) []RebalanceMove {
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

	caps := capacitiesV32(receivers, in.Load, total)

	// Shed pool: every partition a node holds beyond its capacity. Draining
	// nodes (capacity 0) shed all; over-capacity receivers shed the overflow.
	// Deterministic order (by node, then partition) keeps the plan stable.
	var pool []shedItemV32
	nodes := sortedKeys(in.Movable)
	for _, node := range nodes {
		surplus := len(in.Movable[node]) - caps[node] // caps[node]==0 for non-receivers
		if surplus <= 0 {
			continue
		}
		parts := append([]PartitionRef(nil), in.Movable[node]...)
		sort.Slice(parts, func(i, j int) bool { return less(parts[i], parts[j]) })
		for _, p := range parts[:surplus] {
			pool = append(pool, shedItemV32{from: node, part: p})
		}
	}
	if len(pool) == 0 {
		return nil
	}

	// Remaining open slots per receiver.
	deficit := make(map[string]int, len(receivers))
	for _, r := range receivers {
		if d := caps[r] - in.Load[r]; d > 0 {
			deficit[r] = d
		}
	}

	moves := make([]RebalanceMove, 0, len(pool))
	for _, item := range pool {
		to := pickReceiverV32(receivers, deficit, item, in.Avoid)
		if to == "" {
			break // no capacity left (shouldn't happen: pool size == total deficit)
		}
		deficit[to]--
		if deficit[to] == 0 {
			delete(deficit, to)
		}
		moves = append(moves, RebalanceMove{Partition: item.part, From: item.from, To: to})
	}
	return moves
}

type shedItemV32 struct {
	from string
	part PartitionRef
}

// capacitiesV32 assigns each receiver floor(total/R) plus, for the receivers
// currently holding the most, one of the R−remainder extra slots — so the
// nodes that already hold the ceil count keep it and don't shed needlessly.
func capacitiesV32(receivers []string, load map[string]int, total int) map[string]int {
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

// pickReceiverV32 chooses the destination for one shed partition: the receiver
// with the most remaining deficit, avoiding a discouraged move when an
// equally-deficient alternative exists. Deterministic tie-break by ID.
func pickReceiverV32(receivers []string, deficit map[string]int, item shedItemV32, avoid func(RebalanceMove) bool) string {
	best, bestDef := "", 0
	bestAvoided := true
	for _, r := range receivers {
		d := deficit[r]
		if d <= 0 || r == item.from {
			continue
		}
		avoided := avoid != nil && avoid(RebalanceMove{Partition: item.part, From: item.from, To: r})
		// Prefer: not-avoided over avoided; then more deficit; then lower ID.
		better := best == ""
		if !better && bestAvoided != avoided {
			better = !avoided // a non-avoided candidate beats an avoided one
		} else if !better && d != bestDef {
			better = d > bestDef
		}
		if better {
			best, bestDef, bestAvoided = r, d, avoided
		}
	}
	return best
}
