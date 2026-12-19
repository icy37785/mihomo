package smartexternal

import "time"

const (
	udpTrialWindow = 2 * time.Hour
	udpTrialLimit  = 512 // across all groups, including success watermarks
)

type udpTrialKey struct{ service, endpoint string }
type udpTrialHistory struct {
	order    uint64
	timeouts [3]time.Time
}

func (h udpTrialHistory) delayed(now time.Time) bool {
	return !h.timeouts[0].IsZero() && now.Before(h.timeouts[0].Add(udpTrialWindow))
}

// Socket handoff confirms a preferred timeout, but only a reply on the
// delivered socket can clear it. Retain no selection or candidate snapshot.
func (s *Store) RecordUDPTrial(v Selection, preferred, winner, reason string, now time.Time) func(time.Time) {
	group, order, scope := trialGroupKey(v.scope), v.udpOrder, v.trialScope
	current := func(at time.Time) bool {
		return order != 0 && scope != nil && !s.policyDisabled && s.trials[group] == scope && s.snapshot.Mode == "apply" && at.Before(s.snapshot.AsOf.Add(Lifetime))
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if !current(now) || winner == "" || v.scope.Network != "udp" {
		return nil
	}
	if preferred != winner && reason == "preferred_attempt_timeout" {
		s.updateUDPTrial(udpTrialKey{group, preferred}, order, true, now)
	}
	return func(at time.Time) {
		s.mu.Lock()
		defer s.mu.Unlock()
		if current(at) && !at.Before(now) {
			s.updateUDPTrial(udpTrialKey{group, winner}, order, false, at)
		}
	}
}

func (s *Store) updateUDPTrial(k udpTrialKey, order uint64, timeout bool, now time.Time) {
	if k.endpoint == "" {
		return
	}
	if s.udpHistory == nil {
		s.udpHistory = make(map[udpTrialKey]udpTrialHistory)
	}
	h, exists := s.udpHistory[k]
	if order <= h.order {
		return
	}
	if !exists && len(s.udpHistory) >= udpTrialLimit {
		var oldest udpTrialKey
		var first uint64
		for key, prev := range s.udpHistory {
			if first == 0 || prev.order < first {
				oldest, first = key, prev.order
			}
		}
		delete(s.udpHistory, oldest)
	}
	next := udpTrialHistory{order: order}
	if timeout {
		next.timeouts = [3]time.Time{h.timeouts[1], h.timeouts[2], now}
	}
	s.udpHistory[k] = next
}
