package smartexternal

import "time"

const (
	tcpTrialWindow = 30 * time.Minute
	tcpTrialLimit  = 512
	tcpTrialFullMS = 2000
)

type tcpTrialKey struct{ service, node string }
type tcpTrialSample struct {
	at   time.Time
	lost bool
}

type tcpTrialHistory struct {
	samples   [16]tcpTrialSample
	shortened int
	last      time.Time
}

func (s *Store) validTCPTrial(v Selection, node string, now time.Time) bool {
	return v.Trial && v.trialScope != nil && node != "" && v.scope.Network == "tcp" &&
		len(v.scope.Chains) > 0 && v.scope.Chains[0] != "" && v.scope.Identity == s.identity &&
		v.epoch == s.feedbackEpoch && !s.policyDisabled && s.snapshot.Mode == "apply" &&
		s.trials[trialGroupKey(v.scope)] == v.trialScope && now.Before(s.snapshot.AsOf.Add(Lifetime))
}

// Keep the same configuration and Smart group. Display names must not carry
// trial timing across reloads. Only two-second schedules supply baseline data.
func (s *Store) PlanTCPTrial(v Selection, node string, now time.Time) *TCPTrialWait {
	s.mu.Lock()
	defer s.mu.Unlock()
	if !s.validTCPTrial(v, node, now) {
		return nil
	}
	p := &TCPTrialWait{CapMS: tcpTrialFullMS}
	h := s.tcpHistory[tcpTrialKey{trialGroupKey(v.scope), node}]
	if h == nil {
		return p
	}
	for _, sample := range h.samples {
		if sample.at.IsZero() || sample.at.After(now) || !now.Before(sample.at.Add(tcpTrialWindow)) {
			continue
		}
		p.Samples++
		if sample.lost {
			p.RaceLosses++
		}
	}
	if p.Samples < 8 || p.RaceLosses*5 < p.Samples*2 {
		return p
	}
	if h.shortened >= 3 {
		p.Recheck = true
		return p
	}
	p.CapMS = 1750
	if p.RaceLosses*5 >= p.Samples*3 {
		p.CapMS = 1500
	}
	return p
}

// Limit the existing half-budget delay. The caller keeps the request deadline
// and may launch alternatives immediately on a preferred transport error.
func (p *TCPTrialWait) Limit(wait time.Duration) time.Duration {
	capMS := int64(tcpTrialFullMS)
	if p != nil {
		capMS = p.CapMS
	}
	if limit := time.Duration(capMS) * time.Millisecond; wait > limit {
		wait = limit
	}
	if wait < 0 {
		wait = 0
	}
	if p != nil {
		p.HeadStartMS = wait.Milliseconds()
	}
	return wait
}

// Earlier competition censors the ordinary two-second result. Count neither
// wins nor losses on shortened schedules, and periodically sample the baseline.
func (s *Store) RecordTCPTrial(v Selection, node string, p *TCPTrialWait, reason string, now time.Time) {
	if p == nil || p.HeadStartMS != p.CapMS || (reason != "" && reason != "preferred_race_lost") {
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if !s.validTCPTrial(v, node, now) {
		return
	}
	k := tcpTrialKey{trialGroupKey(v.scope), node}
	h := s.tcpHistory[k]
	if p.CapMS != tcpTrialFullMS {
		if h != nil && h.shortened < 3 {
			h.shortened++
		}
		return
	}
	if h == nil {
		if s.tcpHistory == nil {
			s.tcpHistory = make(map[tcpTrialKey]*tcpTrialHistory)
		}
		if len(s.tcpHistory) >= tcpTrialLimit {
			var oldest tcpTrialKey
			var first time.Time
			for key, v := range s.tcpHistory {
				if first.IsZero() || v.last.Before(first) {
					oldest, first = key, v.last
				}
			}
			delete(s.tcpHistory, oldest)
		}
		h = &tcpTrialHistory{}
		s.tcpHistory[k] = h
	}
	copy(h.samples[:], h.samples[1:])
	h.samples[len(h.samples)-1] = tcpTrialSample{now, reason == "preferred_race_lost"}
	h.shortened, h.last = 0, now
}
