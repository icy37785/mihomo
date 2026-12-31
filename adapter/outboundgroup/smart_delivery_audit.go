package outboundgroup

import (
	"time"

	C "github.com/metacubex/mihomo/constant"
	"github.com/metacubex/mihomo/tunnel/statistic"
)

// Sample the actual comparison. Never repeat exit eligibility checks for
// logging: they can acquire a half-open lease.
type deliveryAudit struct {
	testURL      string
	before, pool map[string]int
	reasons      map[string]string
	history      map[string]deliveryHistoryAudit
}

type deliveryHistoryAudit struct {
	age    int
	score  deliveryEstimate
	former bool
}

func deliveryRanks(list []C.Proxy) map[string]int {
	ranks := make(map[string]int, len(list))
	for i, p := range list {
		ranks[p.Name()] = i + 1
	}
	return ranks
}

func (s *Smart) sampleDeliveryAudit(pool, selected []C.Proxy, now time.Time) *deliveryAudit {
	if !statistic.SmartTrafficObservationEnabled() {
		return nil
	}
	last := s.deliveryAuditAt.Load()
	if now.Unix()-last < 120 || !s.deliveryAuditAt.CompareAndSwap(last, now.Unix()) {
		return nil
	}
	return &deliveryAudit{
		testURL: s.testUrl, before: deliveryRanks(selected), pool: deliveryRanks(pool),
		reasons: make(map[string]string), history: make(map[string]deliveryHistoryAudit),
	}
}

func (a *deliveryAudit) record(name string, h *serviceHistory, score deliveryEstimate, now time.Time) {
	if a == nil {
		return
	}
	age := -1
	if !h.lastReply.IsZero() {
		age = int(now.Sub(h.lastReply) / time.Second)
	}
	a.history[name] = deliveryHistoryAudit{age, score, h.rediscover(now)}
}

func (a *deliveryAudit) log(flow, group, preferred string, members, selected []C.Proxy, plan deliveryPlan) {
	if a == nil {
		return
	}
	after := deliveryRanks(selected)
	for _, p := range members {
		name := p.Name()
		fields := map[string]int{"native_rank": a.before[name], "planned_rank": after[name], "in_pool": 0}
		if a.pool[name] != 0 {
			fields["in_pool"] = 1
		}
		if h, ok := a.history[name]; ok {
			fields["reply_age_s"] = h.age
			fields["replies"] = h.score.replies
			fields["cost_ms"] = int(h.score.cost)
			if h.former {
				fields["former_reliable"] = 1
			}
		}
		reason := a.reasons[name]
		switch {
		case name == preferred:
			reason = "preferred"
		case a.pool[name] == 0:
			reason = "outside_pool"
		case plan.deferred[name]:
			reason = "delivery_deferred"
		case after[name] > 0:
			reason = "candidate"
		case !p.AliveForTestUrl(a.testURL):
			reason = "unhealthy"
		case reason != "":
			// Preserve the exclusion recorded during planning.
		case a.before[name] > 0:
			reason = "replaced"
		default:
			reason = "not_selected"
		}
		logSmartDecision(map[string]any{"event": "smart_delivery_candidate", "flow_id": flow, "group": group, "network": "tcp", "node": name, "endpoint_id": routeID(p), "route": reason, "candidate_audit": fields})
	}
}
