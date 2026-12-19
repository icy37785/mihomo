package outboundgroup

import (
	"time"

	C "github.com/metacubex/mihomo/constant"
)

// One request owns this trace. Attach the final flow ID after any election
// retry, without taking a second eligibility lease for diagnostics.
type streamAudit struct {
	native  string
	scores  map[string]float64
	reasons map[string]string
}

func (s *Smart) mediaAudit(m *C.Metadata, all, pool, selected []C.Proxy, now time.Time) *streamAudit {
	if len(selected) == 0 {
		return nil
	}
	scope := streamScope(m)
	a := &streamAudit{native: selected[0].Name(), scores: make(map[string]float64), reasons: make(map[string]string)}
	ids := s.routes(all).ids
	for _, p := range all {
		name := p.Name()
		v, ok := s.streams().Get(streamKey{scope, ids[name], m.NetWork})
		if !ok && name != a.native {
			continue
		}
		score := v.score(now)
		if score == 0 && name != a.native {
			continue
		}
		a.scores[name] = score
		a.reasons[name] = "outside_pool"
		if v.avoided(now) {
			a.reasons[name] = "media_cooldown"
		}
	}
	for _, p := range pool {
		if _, ok := a.scores[p.Name()]; ok {
			a.reasons[p.Name()] = "not_compared"
		}
	}
	return a
}

func (a *streamAudit) log(flow, group, preferred string) {
	if a == nil {
		return
	}
	for node, score := range a.scores {
		reason := a.reasons[node]
		if node == preferred {
			reason = "preferred"
		}
		logSmartDecision(map[string]any{"event": "smart_media_candidate", "flow_id": flow, "group": group, "network": "tcp", "node": node, "route": reason, "candidate_audit": map[string]int{"score_x100": int(score * 100), "native_x100": int(a.scores[a.native] * 100)}})
	}
}
