package outboundgroup

import (
	"context"
	"encoding/json"
	"time"

	"github.com/metacubex/mihomo/component/smartexternal"
	C "github.com/metacubex/mihomo/constant"
	"github.com/metacubex/mihomo/log"
)

type smartExternalChoice struct {
	proxy     C.Proxy
	selection smartexternal.Selection
	reason    string
}

func (s *Smart) externalChoice(ctx context.Context, metadata *C.Metadata, members, native []C.Proxy, pinned bool) smartExternalChoice {
	if !s.preserveActiveConnections || s.selected.Load() != "" || len(native) == 0 {
		return smartExternalChoice{}
	}
	selection := smartexternal.Default.Selection(ctx, smartexternal.RequestScope(ctx, metadata, s.Name()), time.Now())
	if !selection.Trial && !selection.HasBonus {
		return smartExternalChoice{}
	}
	udp := metadata.NetWork == C.UDP
	members = s.downloadCandidates(metadata, members)
	names, weights := s.freshCandidateNames(metadata.SmartTarget, udp)
	candidates, _ := s.filterProxies(metadata, metadata.WildcardTarget, names, weights, members, len(members), udp, nil)
	eligible := s.eligibleMembers(metadata, members, udp)
	incumbent := native[0]
	tier := s.getPriorityFactor(incumbent.Name())
	ordered := make([]string, 0, len(candidates))
	scores := make(map[string]float64, len(names))
	for i, name := range names {
		if i < len(weights) {
			scores[name] = weights[i]
		}
	}
	var unweighted, weighted string
	var baseScore, adjustedScore float64
	for _, p := range candidates {
		name := p.Name()
		if eligible[name] == nil || p.Type() < C.Shadowsocks && p.Type() != C.Compatible || s.getPriorityFactor(name) != tier || s.exitWatch.Suspected(metadata.WildcardTarget, name) {
			continue
		}
		ordered = append(ordered, name)
		score := scores[name]
		if score == 0 {
			score = 1 / (1 + float64(p.LastDelayForTestUrl(s.testUrl)))
		}
		adjusted := score * (1 + selection.Entries[name].EffectivePoints)
		if unweighted == "" || score > baseScore {
			unweighted, baseScore = name, score
		}
		if weighted == "" || adjusted > adjustedScore {
			weighted, adjustedScore = name, adjusted
		}
	}
	name, reason := weighted, "relative_advantage"
	if selection.Trial {
		if challenger := smartexternal.Default.Challenger(selection, ordered, incumbent.Name()); challenger != "" {
			name, reason = challenger, "trial"
		}
	}
	if unweighted == "" {
		return smartExternalChoice{}
	}
	selection.Comparison = &smartexternal.SelectionComparison{
		Trial: reason == "trial", CacheState: "unknown",
		UnweightedFirst: unweighted, WeightedFirst: weighted,
		RankChanged: unweighted != weighted, PreferredNode: name,
		NativePreferenceChange: "unknown",
	}
	if pinned {
		selection.Comparison.CacheState = "reusable"
		selection.Comparison.CachedNode = incumbent.Name()
		selection.Comparison.NativePreferenceChange = "same"
		if name != incumbent.Name() {
			selection.Comparison.NativePreferenceChange = "changed"
		}
	}
	if name == incumbent.Name() || (reason == "relative_advantage" && ((!pinned && weighted == unweighted) || selection.Entries[name].EffectivePoints == 0)) {
		return smartExternalChoice{selection: selection, reason: "native"}
	}
	return smartExternalChoice{proxy: eligible[name], selection: selection, reason: reason}
}

func (c smartExternalChoice) record(conn C.Connection, node, group, reason string) {
	if c.selection.Comparison == nil {
		return
	}
	receipt := c.selection.Receipt(node, reason, time.Now())
	if chain, ok := c.selection.ResolvedChain(node, conn.Chains(), group); ok {
		receipt.Chains = chain
	} else if reason != "native" {
		receipt.Applied = false
		receipt.WinnerRecheck = "chain_mismatch"
	}
	smartLogExternalDecision(receipt)
}

func (c smartExternalChoice) matchesChain(conn C.Connection, group string) bool {
	_, ok := c.selection.ResolvedChain(c.proxy.Name(), conn.Chains(), group)
	return ok
}

func (c smartExternalChoice) logRejected(network string, err error) {
	if err != nil {
		log.Debugln("[Smart] External %s candidate %q failed: %v", network, c.proxy.Name(), err)
	} else {
		log.Debugln("[Smart] External %s candidate %q discarded after route or policy change", network, c.proxy.Name())
	}
}

func (s *Smart) externalChoiceCurrent(choice smartExternalChoice, members []C.Proxy) bool {
	return choice.proxy != nil && s.selected.Load() == "" && sameRecoveryMembers(s.GetProxies(false), members) &&
		smartexternal.Default.Current(choice.selection, choice.proxy.Name(), time.Now())
}

// The ordinary candidate list keeps most of the original deadline if the
// preferred alternative cannot establish its channel.
func externalAttemptContext(ctx context.Context) (context.Context, context.CancelFunc) {
	budget := C.DefaultTCPTimeout / 3
	if deadline, ok := ctx.Deadline(); ok {
		if remaining := time.Until(deadline) / 3; remaining < budget {
			budget = remaining
		}
	}
	return context.WithTimeout(ctx, budget)
}

func smartLogExternalDecision(decision smartexternal.Decision) {
	data, err := json.Marshal(decision)
	if err != nil {
		log.Warnln("[SmartExternalReward] encode decision: %v", err)
		return
	}
	log.Debugln("[SmartExternalReward] %s", data)
}
