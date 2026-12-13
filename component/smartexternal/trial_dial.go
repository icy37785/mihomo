package smartexternal

import "time"

const (
	trialDialFailureWindow = 2 * time.Minute
	trialDialAvoidance     = time.Minute
	trialDialHistoryLimit  = 64
)

type trialDialResult struct {
	at, avoidUntil time.Time
	request        uint64
	errors         int
}

// 只接纳已交付的探索首选，或同一请求有替补成功佐证的首选传输错误。
func (s *Store) RecordTrialDial(v Selection, node string, connected bool, now time.Time) {
	s.mu.Lock()
	defer s.mu.Unlock()
	state := v.trialScope
	if s.policyDisabled || state == nil || v.Revision != s.snapshot.Revision || s.trials[trialGroupKey(v.scope)] != state || !now.Before(s.snapshot.AsOf.Add(Lifetime)) {
		return
	}
	if state.dialResults == nil {
		state.dialResults = make(map[string]trialDialResult)
	}
	results := state.dialResults
	for name, result := range results {
		if !now.Before(result.at.Add(trialDialFailureWindow)) {
			delete(results, name)
		}
	}
	previous := results[node]
	if v.trialSequence <= previous.request {
		return
	}
	if previous.request == 0 && len(results) >= trialDialHistoryLimit {
		var oldest string
		var first trialDialResult
		for name, result := range results {
			if first.request == 0 || result.at.Before(first.at) || result.at.Equal(first.at) && result.request < first.request {
				oldest, first = name, result
			}
		}
		delete(results, oldest)
	}

	if connected {
		results[node] = trialDialResult{at: now, request: v.trialSequence}
		return
	}
	previous.request = v.trialSequence
	if !now.Before(previous.avoidUntil) {
		previous.at = now
		previous.errors++
		if previous.errors >= 2 {
			previous.avoidUntil = now.Add(trialDialAvoidance)
			previous.errors = 0
		}
	}
	results[node] = previous
}
