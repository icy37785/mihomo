package outboundgroup

import (
	"sort"
	"time"

	C "github.com/metacubex/mihomo/constant"
)

// Only associations that subsequently delivered data inform this budget.
// Keep TCP setup times and UDP first-packet latency out of the distribution.
type streamDialHistory struct {
	samples [12]struct {
		at time.Time
		ms int64
	}
	next int
}

func (h *streamDialHistory) add(now time.Time, ms int64) {
	h.samples[h.next].at, h.samples[h.next].ms = now, ms
	h.next = (h.next + 1) % len(h.samples)
}

func (v streamStatus) udpFloor(now time.Time) time.Duration {
	if v.score(now) < 1 {
		return 0
	}
	floor := 450 * time.Millisecond
	if v.wave.at.After(v.lastIssue) && now.Sub(v.wave.at) < 30*time.Second && v.wave.floor > floor {
		floor = v.wave.floor
	}
	if v.dials == nil {
		return floor
	}
	var values [12]int
	n := 0
	for _, p := range v.dials.samples {
		if p.at.After(v.lastIssue) && now.Sub(p.at) < streamMemory {
			values[n] = int(p.ms)
			n++
		}
	}
	if n >= 3 {
		sort.Ints(values[:n])
		p90 := time.Duration(values[(9*n-1)/10]) * time.Millisecond
		if 2*p90 > floor {
			floor = 2 * p90
		}
	}
	if floor > 1200*time.Millisecond {
		return 1200 * time.Millisecond
	}
	return floor
}

func streamDialBudget(base, floor, remaining time.Duration, count int) time.Duration {
	if base < floor {
		base = floor
	}
	if count > 1 {
		share := remaining / time.Duration(count)
		// A proven first route can borrow time, leaving at least half for retries.
		if floor > share {
			share = floor
			if share > remaining/2 {
				share = remaining / 2
			}
		}
		if base > share {
			return share
		}
	}
	if base > remaining {
		return remaining
	}
	return base
}

// Rebuild only after a failure. Cached selections may contain just one
// member. Preserve native tie order, priority boundaries and retry exclusions.
func (s *Smart) streamBackups(m *C.Metadata, pool, native []C.Proxy, failed C.Proxy) []C.Proxy {
	eligible := s.eligibleMembers(m, pool, true)
	seen := map[string]bool{routeID(failed): true}
	ids := s.memberIDs(pool)
	var result []C.Proxy
	add := func(p C.Proxy) {
		id := ids(p)
		if seen[id] || eligible[p.Name()] == nil {
			return
		}
		seen[id] = true
		result = append(result, p)
	}
	for _, p := range native {
		add(p)
	}
	for _, p := range pool {
		add(p)
	}
	if len(s.policyPriority) > 0 && !s.prioritySortOnly {
		sort.SliceStable(result, func(i, j int) bool {
			return s.getPriorityFactor(result[i].Name()) > s.getPriorityFactor(result[j].Name())
		})
	}
	return result
}

// Re-read shared observations immediately before each backup dial. Reserve
// unknown exits briefly so concurrent fallbacks spread out until replies arrive.
func (s *Smart) takeMediaBackup(scope string, candidates []C.Proxy, now time.Time, used map[string]bool) (C.Proxy, []C.Proxy) {
	if len(candidates) == 0 {
		return nil, nil
	}
	tier := s.getPriorityFactor(candidates[0].Name())
	for {
		best, score := s.mediaBackupIndex(scope, candidates, now, tier, used, false)
		p := candidates[best]
		if score == 0 {
			claimed := false
			s.streams().Compute(streamKey{scope, routeID(p), C.UDP}, func(v streamStatus, _ bool) (streamStatus, bool) {
				if v.backupScore(now) == 0 {
					v.pendingUntil = now.Add(3 * time.Second)
					claimed = true
				}
				return v, false
			})
			if !claimed {
				continue
			}
		}
		return p, append(candidates[:best], candidates[best+1:]...)
	}
}

// Prefer independent paths within the same priority and evidence class.
// A known reply still beats an untested path, even on a shared hop.
func (s *Smart) mediaBackupIndex(scope string, candidates []C.Proxy, now time.Time, tier float64, used map[string]bool, parallel bool) (int, float64) {
	best, score, rank := 0, -2., -2.
	for i, p := range candidates {
		// A parallel dial must be independent. A shared serial favorite
		// must not hide an eligible independent racer.
		if s.getPriorityFactor(p.Name()) != tier || parallel && used[smartHop(p)] {
			continue
		}
		key := streamKey{scope, routeID(p), C.UDP}
		v, _ := s.streams().Get(key)
		value := v.backupScore(now)
		order := value
		if !parallel && value == 0 && v.rank(now) == 0 && s.canBorrowCapacity(key, v, C.TCP, now) {
			order = .1 // Below any native reply. Keep the unknown reservation.
		}
		better := order > rank
		if len(used) > 0 && (order == rank || order > 1 && rank > 1) {
			shared, bestShared := used[smartHop(p)], used[smartHop(candidates[best])]
			if shared != bestShared {
				better = !shared
			}
		}
		if better {
			best, score, rank = i, value, order
		}
	}
	return best, score
}

const (
	mediaReserveWindow = 1500 * time.Millisecond
	mediaReserveCount  = 3
)

type udpWave struct {
	at    time.Time
	floor time.Duration
	retry time.Time
}

// Timeouts are lower bounds, not successful dial samples. Give overlapping
// dials one shared correction and one retry, without multiplying the floor.
func (s *Smart) mediaTimeout(key streamKey, start, now time.Time, budget, left time.Duration, primary bool) (retry bool) {
	s.streams().Compute(key, func(v streamStatus, found bool) (streamStatus, bool) {
		score := v.score(now)
		if score < 1 {
			if !primary && score == 0 {
				v.pendingUntil = now.Add(3 * time.Second)
				return v, false
			}
			return v, !found
		}
		if start.Before(v.lastIssue) {
			return v, false
		}
		if now.Sub(v.wave.at) >= 3*time.Second {
			floor := budget + budget/2
			if floor > 1200*time.Millisecond {
				floor = 1200 * time.Millisecond
			}
			if now.Sub(v.wave.at) >= 30*time.Second || floor > v.wave.floor {
				v.wave.floor = floor
			}
			v.wave.at = now
		}
		if primary && score > 1 && left >= 800*time.Millisecond && now.Sub(v.wave.retry) >= 3*time.Second && !start.Before(v.wave.retry) {
			v.wave.retry = now
			retry = true
		}
		return v, false
	})
	return
}

// The retry and all alternatives share a single absolute deadline.
func mediaReserveBudget(left time.Duration, retry bool) time.Duration {
	cap := 500 * time.Millisecond
	if retry {
		left /= 2
		cap = 650 * time.Millisecond
	}
	if left < cap {
		return left
	}
	return cap
}
