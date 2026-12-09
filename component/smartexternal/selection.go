package smartexternal

import (
	"context"
	"encoding/json"
	"net/netip"
	"strings"
	"sync"
	"time"

	C "github.com/metacubex/mihomo/constant"
	"golang.org/x/net/publicsuffix"
)

type requestKey struct{}
type requestScopes struct {
	mu   sync.Mutex
	seen map[string]bool
}

// Tunnel retries and UDP cooldown reselections reuse the same request budget.
func WithRequest(ctx context.Context) context.Context {
	if ctx.Value(requestKey{}) != nil {
		return ctx
	}
	return context.WithValue(ctx, requestKey{}, &requestScopes{})
}
func firstRequest(ctx context.Context, key string) bool {
	r, _ := ctx.Value(requestKey{}).(*requestScopes)
	if r == nil {
		return true
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.seen[key] {
		return false
	}
	if r.seen == nil {
		r.seen = map[string]bool{}
	}
	r.seen[key] = true
	return true
}

type groupRouteKey struct{}
type groupHop struct {
	name  string
	outer *groupHop
}

func WithGroup(ctx context.Context, p C.ProxyAdapter) context.Context {
	if ctx.Value(requestKey{}) == nil || p.Type() < C.Relay || p.Type() > C.Smart {
		return ctx
	}
	outer, _ := ctx.Value(groupRouteKey{}).(*groupHop)
	return context.WithValue(ctx, groupRouteKey{}, &groupHop{p.Name(), outer})
}

func RequestScope(ctx context.Context, m *C.Metadata, group string) Scope {
	if m.Type == C.INNER || !m.SrcIP.IsValid() || m.ObservationConfigurationID == "" {
		return Scope{}
	}
	host, source, family := TrafficScope(m)
	q := Scope{Identity: Identity{ConfigurationID: m.ObservationConfigurationID}, SourceIP: source, Host: host, Network: m.NetWork.String(), AddressFamily: family}
	hop, _ := ctx.Value(groupRouteKey{}).(*groupHop)
	if hop == nil || hop.name != group {
		q.Chains = append(q.Chains, group)
	}
	for ; hop != nil; hop = hop.outer {
		q.Chains = append(q.Chains, hop.name)
	}
	return q
}

// TrafficScope is shared by the dial-time matcher and the traffic producers.
func TrafficScope(m *C.Metadata) (host, source, family string) {
	host, family = m.ObservationHost, "unknown"
	if host == "" {
		host = m.Host
	}
	if m.SrcIP.IsValid() {
		source = m.SrcIP.Unmap().String()
	}
	if m.DstIP.IsValid() {
		ip := m.DstIP.Unmap()
		if host == "" {
			host = ip.String()
		}
		family = "ipv6"
		if ip.Is4() {
			family = "ipv4"
		}
	}
	return strings.ToLower(strings.TrimSuffix(host, ".")), source, family
}

func routeKey(source, host, net, family string, groups []string) string {
	data, _ := json.Marshal([]any{source, host, net, family, groups})
	return string(data)
}

type trialState struct {
	lastUsed      time.Time
	requests      uint64
	tried         map[string]uint64
	confirmations map[string]uint64
}

func (s *Store) indexRoutes(now time.Time) {
	routes := map[string][]Entry{}
	active := map[string]bool{}
	if s.snapshot.Mode == "apply" {
		for _, e := range s.snapshot.Entries {
			if !now.Before(e.ExpiresAt) {
				continue
			}
			key := routeKey(e.SourceIP, e.Hosts[0], e.Network, e.AddressFamily, e.Chains[1:])
			routes[key] = append(routes[key], e)
			active[routeKey(e.SourceIP, e.Service, e.Network, e.AddressFamily, e.Chains[1:])] = true
		}
	}
	s.routes = routes
	if s.trials == nil {
		s.trials = map[string]*trialState{}
	}
	for key := range s.trials {
		if s.snapshot.Mode != "apply" || (!active[key] && !now.Before(s.trials[key].lastUsed.Add(Lifetime))) {
			delete(s.trials, key)
		}
	}
}

type Selection struct {
	Comparison *SelectionComparison
	scope      Scope
	serviceKey string
	Trial      bool
	Request    uint64
	Revision   uint64
	Entries    map[string]EvaluatedEntry
	HasBonus   bool
}

func (s *Store) Selection(ctx context.Context, q Scope, now time.Time) Selection {
	if q.ConfigurationID == "" || q.Host == "" {
		return Selection{}
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.policyDisabled || q.ConfigurationID != s.identity.ConfigurationID || s.snapshot.Mode != "apply" || now.Before(s.snapshot.AsOf) || !now.Before(s.snapshot.AsOf.Add(Lifetime)) {
		return Selection{}
	}
	key := routeKey(q.SourceIP, q.Host, q.Network, q.AddressFamily, q.Chains)
	v := Selection{scope: q, Revision: s.snapshot.Revision}
	v.scope.Identity = s.identity
	for _, e := range s.routes[key] {
		if !now.Before(e.ExpiresAt) {
			continue
		}
		if v.Entries == nil {
			v.Entries = map[string]EvaluatedEntry{}
			v.serviceKey = routeKey(q.SourceIP, e.Service, q.Network, q.AddressFamily, q.Chains)
		}
		proof := s.evaluate(e, now)
		v.Entries[e.Chains[0]] = proof
		if proof.EffectivePoints > 0 {
			v.HasBonus = true
		}
	}
	if v.Entries == nil {
		// Cold paths also get real trials. LocalClash owns any configured
		// service mapping once a scoped traffic sample has been published.
		host := strings.ToLower(strings.TrimSuffix(q.Host, "."))
		service := host
		if _, err := netip.ParseAddr(host); err != nil {
			if domain, err := publicsuffix.EffectiveTLDPlusOne(host); err == nil {
				service = domain
			}
		}
		v.serviceKey = routeKey(q.SourceIP, service, q.Network, q.AddressFamily, q.Chains)
	}
	state := s.trials[v.serviceKey]
	if state == nil && len(s.trials) >= 8192 {
		return v
	}
	if state == nil {
		state = &trialState{tried: map[string]uint64{}}
		s.trials[v.serviceKey] = state
	}
	state.lastUsed = now
	if !firstRequest(ctx, key) {
		return Selection{}
	}
	state.requests++
	v.Request = state.requests
	v.Trial = state.requests%10 == 0
	return v
}

// Reserve the least recently tried eligible alternative. Unsampled paths get
// the first opportunity; the baseline still wins ordinary unscored requests.
func (s *Store) Challenger(v Selection, ordered []string, incumbent string) string {
	s.mu.Lock()
	defer s.mu.Unlock()
	state := s.trials[v.serviceKey]
	if s.policyDisabled || state == nil || v.scope.Identity != s.identity || v.Revision != s.snapshot.Revision {
		return ""
	}
	var chosen string
	var last uint64
	var observed bool
	var confirmation bool
	for _, name := range ordered {
		if name == incumbent {
			continue
		}
		if e, ok := v.Entries[name]; ok && e.Eligibility != "eligible" {
			continue
		}
		n := state.tried[name]
		e, sampled := v.Entries[name]
		confirm := sampled && e.ConfirmationFlow > state.confirmations[name]
		if chosen == "" || (!confirmation && confirm) || (confirmation == confirm && (n < last || (n == last && observed && !sampled))) {
			confirmation = confirm
			observed = sampled
			chosen = name
			last = n
		}
	}
	if chosen != "" {
		state.tried[chosen] = state.requests
		if confirmation {
			if state.confirmations == nil {
				state.confirmations = map[string]uint64{}
			}
			state.confirmations[chosen] = v.Entries[chosen].ConfirmationFlow
		}
	}
	return chosen
}

func (v Selection) Receipt(node, reason string, now time.Time) Decision {
	e := v.Entries[node]
	return Decision{SchemaVersion: 1, Event: "external_reward_selected", At: now, CoreVersion: v.scope.CoreVersion, RuntimeID: v.scope.RuntimeID, ConfigurationID: v.scope.ConfigurationID, Revision: v.Revision, EntryID: e.ID, SourceIP: v.scope.SourceIP, Destination: v.scope.Host, Network: v.scope.Network, Chains: append([]string{node}, v.scope.Chains...), EffectivePoints: e.EffectivePoints, Eligibility: e.Eligibility, Applied: reason == "relative_advantage", WinnerRecheck: reason, SelectionComparison: v.Comparison}
}

// Current rejects choices invalidated between selection and use.
func (s *Store) Current(v Selection, node string, now time.Time) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.policyDisabled || v.scope.Identity != s.identity || v.Revision != s.snapshot.Revision ||
		now.Before(s.snapshot.AsOf) || !now.Before(s.snapshot.AsOf.Add(Lifetime)) {
		return false
	}
	if entry, ok := v.Entries[node]; ok {
		return s.evaluate(entry.Entry, now).Eligibility == "eligible"
	}
	return true
}

// ResolvedChain verifies the terminal adapter and reconstructs the chain
// which outer groups will append after Smart returns.
func (v Selection) ResolvedChain(node string, inner C.Chain, group string) (C.Chain, bool) {
	if len(inner) != 1 || inner[0] != node || len(v.scope.Chains) == 0 || v.scope.Chains[0] != group {
		return nil, false
	}
	return append(append(C.Chain(nil), inner...), v.scope.Chains...), true
}
