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

// Only the UDP trial coordinator calls this after delivering a channel.
// A newer successful preference or alternate also clears prior timeouts.
// Keep ordering across reloads, but reject late results from old snapshots.
func (s *Store) RecordUDPTrial(v Selection, preferred, winner, reason string, now time.Time) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if v.udpOrder == 0 || v.trialScope == nil || s.policyDisabled || s.trials[trialGroupKey(v.scope)] != v.trialScope || s.snapshot.Mode != "apply" || !now.Before(s.snapshot.AsOf.Add(Lifetime)) {
		return
	}
	if preferred != winner && (reason == "preferred_attempt_timeout" || reason == "preferred_error") {
		s.updateUDPTrial(udpTrialKey{trialGroupKey(v.scope), preferred}, v.udpOrder, reason == "preferred_attempt_timeout", now)
	}
	s.updateUDPTrial(udpTrialKey{trialGroupKey(v.scope), winner}, v.udpOrder, false, now)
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
