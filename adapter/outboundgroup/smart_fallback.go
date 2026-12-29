package outboundgroup

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	C "github.com/metacubex/mihomo/constant"
	"github.com/metacubex/mihomo/log"
	"github.com/metacubex/mihomo/tunnel"
)

var errSmartNoEligible = errors.New("smart selection has no fresh proxy")

type smartFallback struct {
	group                  C.Proxy
	on                     []string
	noEligible, dialFailed bool
}

func parseSmartFallback(config map[string]any, opt GroupCommonOption, proxies map[string]C.Proxy) (*smartFallback, error) {
	_, hasGroup := config["fallback-group"]
	_, hasOn := config["fallback-on"]
	if !hasGroup && !hasOn && opt.FallbackGroup == "" && opt.FallbackOn == nil {
		return nil, nil
	}
	name, ok := config["fallback-group"].(string)
	if opt.Type != "smart" || !ok || strings.TrimSpace(name) == "" || name == opt.Name || len(opt.FallbackOn) == 0 {
		return nil, errors.New("Smart requires a distinct fallback-group and non-empty fallback-on list")
	}
	group := proxies[name]
	if group == nil || group.Type() != C.Smart {
		return nil, fmt.Errorf("fallback-group %q must name a Smart group", name)
	}
	for _, member := range opt.Proxies {
		if member == name {
			return nil, fmt.Errorf("fallback-group %q cannot compete in the primary group", name)
		}
	}
	f := &smartFallback{group: group, on: opt.FallbackOn}
	for _, event := range f.on {
		switch {
		case event == "no-eligible-candidate" && !f.noEligible:
			f.noEligible = true
		case event == "dial-failed" && !f.dialFailed:
			f.dialFailed = true
		default:
			return nil, fmt.Errorf("unknown or duplicate fallback-on event %q", event)
		}
	}
	return f, nil
}

type smartAttemptKey struct{}
type smartAttempts struct {
	owner *Smart
	names map[string]bool
	ids   map[string]bool
	hops  map[string]bool
}

// Called by the election owner at launch, never by racing dial goroutines.
func (s *Smart) notePrimaryAttempt(ctx context.Context, proxy C.Proxy) {
	if s.fallback == nil {
		return
	}
	if a, _ := ctx.Value(smartAttemptKey{}).(*smartAttempts); a != nil && a.owner == s {
		a.names[proxy.Name()] = true
		if s.adaptive != nil {
			if a.ids == nil {
				a.ids = make(map[string]bool)
			}
			a.ids[routeID(proxy)] = true
		}
		if hop := smartHop(proxy); hop != "" {
			if a.hops == nil {
				a.hops = map[string]bool{}
			}
			a.hops[hop] = true
		}
	}
}

type smartBackupKey struct{}
type smartBackup struct {
	ids   map[string]bool
	group string
	skip  map[string]bool
	hops  map[string]bool
}

func (s *Smart) isBackup(ctx context.Context) bool {
	b, _ := ctx.Value(smartBackupKey{}).(*smartBackup)
	return b != nil && b.group == s.Name()
}

// Keep the provider snapshot for winner validation and filter only this request's candidates.
func (s *Smart) dialMembers(ctx context.Context, m *C.Metadata, touch, udp bool) ([]C.Proxy, []C.Proxy) {
	s.streams() // Restore learned roles before the first candidate lookup.
	b, _ := ctx.Value(smartBackupKey{}).(*smartBackup)
	backup := s.isBackup(ctx)
	if s.adaptive == nil && (s.selected.Load() != "" || (!backup && s.fallback == nil)) {
		all := s.GetProxies(touch)
		now := time.Now()
		return all, s.streamCandidates(m, all, s.deliveryCandidates(m, all, all, now), now)
	}
	all := s.groupProxies(touch, !backup && s.fallback == nil)
	if s.adaptive != nil && s.selected.Load() != "" {
		return all, s.adaptiveCandidates(ctx, m, all, all, false)
	}
	var ids map[string]string
	if backup && len(b.ids) > 0 && s.adaptive != nil {
		ids = s.routes(all).ids
	}
	skipped := func(p C.Proxy) bool {
		if b.skip[p.Name()] || len(b.ids) == 0 {
			return b.skip[p.Name()]
		}
		if ids != nil {
			return b.ids[ids[p.Name()]]
		}
		return b.ids[routeID(p)]
	}
	var kept []C.Proxy
	for i, p := range all {
		if backup && skipped(p) || udp && !p.SupportUDP() || !p.AliveForTestUrl(s.testUrl) {
			if kept == nil {
				kept = make([]C.Proxy, i, len(all))
				copy(kept, all[:i])
			}
		} else if kept != nil {
			kept = append(kept, p)
		}
	}
	if kept == nil {
		kept = all
	}
	now := time.Now()
	kept = s.streamCandidates(m, all, s.deliveryCandidates(m, all, kept, now), now)
	if s.adaptive != nil {
		kept = s.adaptiveCandidates(ctx, m, all, kept, !udp && m.Type != C.INNER)
	}
	return all, kept
}

// One primary election, then at most one handoff under the original deadline.
// Never pass the primary's derived target, resolved address or cache scope into
// the backup, or publish its winner through the primary's coordinator.
func withSmartFallback[T C.Connection](ctx context.Context, s *Smart, metadata *C.Metadata,
	primary, backup func(context.Context, *C.Metadata) (T, error)) (T, error) {
	var zero T
	if err := ctx.Err(); err != nil {
		return zero, err
	}
	f := s.fallback
	attempts := &smartAttempts{owner: s, names: make(map[string]bool)}
	if s.isBackup(ctx) {
		prev := ctx.Value(smartBackupKey{}).(*smartBackup)
		attempts.ids = make(map[string]bool)
		for id := range prev.ids {
			attempts.ids[id] = true
		}
		attempts.hops = make(map[string]bool)
		for hop := range prev.hops {
			attempts.hops[hop] = true
		}
		for name := range prev.skip {
			attempts.names[name] = true
		}
	}
	first := context.WithValue(ctx, smartAttemptKey{}, attempts)
	if f.dialFailed {
		// Both public dial entry points supply the protocol deadline.
		deadline, _ := ctx.Deadline()
		limited, cancel := context.WithTimeout(first, time.Until(deadline)/2)
		defer cancel()
		first = limited
	}
	original := *metadata
	c, err := primary(first, metadata)
	if err == nil {
		return c, nil
	}
	if ctx.Err() != nil {
		return zero, ctx.Err()
	}
	if s.selected.Load() != "" || errors.Is(err, context.Canceled) || tunnel.ShouldStopRetry(err) {
		return zero, err
	}
	event := "dial-failed"
	if errors.Is(err, errSmartNoEligible) {
		if !f.noEligible {
			return zero, err
		}
		event = "no-eligible-candidate"
	} else if !f.dialFailed {
		return zero, err
	}
	if original.NetWork == C.UDP && (!s.SupportUDP() || !f.group.SupportUDP()) {
		return zero, err
	}
	log.Debugln("[Smart] Fallback: group=[%s] backup=[%s] event=%s attempted=%d", s.Name(), f.group.Name(), event, len(attempts.names))
	next := context.WithValue(ctx, smartBackupKey{}, &smartBackup{ids: attempts.ids, group: f.group.Name(), skip: attempts.names, hops: attempts.hops})
	// Closure metrics read the tracker UUID assigned after delivery. Use
	// the caller's metadata pointer for both successful paths.
	*metadata = original
	conn, backupErr := backup(next, metadata)
	if backupErr != nil {
		return zero, errors.Join(err, fmt.Errorf("Smart fallback %q: %w", f.group.Name(), backupErr))
	}
	conn.AppendToChains(s)
	return conn, nil
}

func (s *Smart) sharedFailedHop(ctx context.Context, p C.Proxy) bool {
	b, _ := ctx.Value(smartBackupKey{}).(*smartBackup)
	return b != nil && b.group == s.Name() && b.hops[smartHop(p)]
}
