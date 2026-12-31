package outboundgroup

import (
	"context"
	"errors"
	"fmt"
	"io"
	"time"

	C "github.com/metacubex/mihomo/constant"
	"github.com/metacubex/mihomo/tunnel"
	"github.com/metacubex/mihomo/tunnel/statistic"
)

// One coordinator owns the budget, pending candidates and audit for a UDP
// request. Parallel and serial reserves consume the same slots and deadline.
type udpDialPlan struct {
	group                  *Smart
	choice                 *smartExternalChoice
	scope                  string
	primary                C.Proxy
	native, pool, reserves []C.Proxy
	used                   map[string]bool
	end                    time.Time
	count, repeats         int
	retry, expand          bool
}

func (p *udpDialPlan) markHop(proxy C.Proxy) {
	if hop := smartHop(proxy); hop != "" {
		if p.used == nil {
			p.used = make(map[string]bool)
		}
		p.used[hop] = true
	}
}

func (p *udpDialPlan) prepare(ctx context.Context, m *C.Metadata) {
	if !p.end.IsZero() {
		return
	}
	p.end = time.Now().Add(mediaReserveWindow)
	if end, ok := ctx.Deadline(); ok && end.Before(p.end) {
		p.end = end
	}
	p.markHop(p.primary)
	p.reserves = p.group.streamBackups(m, p.pool, p.native, p.primary)
}

func (p *udpDialPlan) charge(proxy C.Proxy) {
	p.count++
	if a := p.choice.audit; a != nil {
		a["backup_attempts"] = p.count
		if p.used[smartHop(proxy)] {
			a["udp_shared_hop"]++
		}
	}
	p.markHop(proxy)
}

func (p *udpDialPlan) next(ctx context.Context, m *C.Metadata) (proxy C.Proxy, budget time.Duration) {
	s := p.group
	if p.expand && p.primary != nil {
		p.prepare(ctx, m)
		budget = mediaReserveBudget(time.Until(p.end), p.retry)
		if budget <= 0 || p.count >= mediaReserveCount {
			return nil, 0
		}
		if p.retry {
			return p.primary, budget
		}
		proxy, p.reserves = s.takeMediaBackup(p.scope, p.reserves, time.Now(), p.used)
		if proxy != nil {
			p.charge(proxy)
		}
		return proxy, budget
	}
	if len(p.native) == 0 {
		return nil, 0
	}
	proxy = p.native[0]
	remaining := len(p.native)
	if p.repeats > 0 {
		p.repeats--
	} else {
		p.native = p.native[1:]
	}
	if p.expand {
		remaining = len(p.pool)
		if remaining > maxSelected {
			remaining = maxSelected
		}
	}
	p.primary = proxy
	budget = s.dialTimeout(m, proxy, C.DefaultUDPTimeout)
	var floor time.Duration
	if p.scope != "" {
		v, _ := s.streams().Get(streamKey{p.scope, routeID(proxy), C.UDP})
		floor = v.udpFloor(time.Now())
	}
	if deadline, ok := ctx.Deadline(); ok {
		budget = streamDialBudget(budget, floor, time.Until(deadline), remaining)
	}
	if a := p.choice.audit; a != nil {
		a["udp_floor_ms"] = int(floor.Milliseconds())
		a["udp_budget_ms"] = int(budget.Milliseconds())
	}

	return proxy, budget
}

func (p *udpDialPlan) dial(ctx context.Context, m *C.Metadata, proxy C.Proxy, budget time.Duration) (udpDialResult, bool) {
	s := p.group
	s.notePrimaryAttempt(ctx, proxy)
	if p.retry && len(p.reserves) > 0 {
		index, score := s.mediaBackupIndex(p.scope, p.reserves, time.Now(), s.getPriorityFactor(p.reserves[0].Name()), p.used, true)
		spare := p.reserves[index]
		if score > 0 && !p.used[smartHop(spare)] {
			result, launched := s.raceMediaRetry(ctx, m, proxy, spare, budget, p.end, p.choice)
			if launched {
				p.charge(spare)
				p.reserves = append(p.reserves[:index], p.reserves[index+1:]...)
				if a := p.choice.audit; a != nil {
					a["udp_parallel"] = 1
				}
			}
			if result.err == nil {
				m.DstIP = result.meta.DstIP
			}
			return result, false
		}
	}
	dial, cancel := context.WithTimeout(ctx, budget)
	defer cancel()
	start := time.Now()
	pc, err := listenSmartPacket(dial, proxy, m)
	return udpDialResult{proxy, pc, m, time.Since(start).Milliseconds(), err, false}, dial.Err() == context.DeadlineExceeded
}

func (p *udpDialPlan) run(ctx context.Context, m *C.Metadata, members []C.Proxy, prior error) (result udpDialResult, hard error) {
	s := p.group
	last := prior
	for attempt := 0; ; attempt++ {
		if ctx.Err() != nil {
			return udpDialResult{err: ctx.Err()}, nil
		}
		proxy, budget := p.next(ctx, m)
		if proxy == nil {
			break
		}
		if err := ctx.Err(); err != nil {
			return udpDialResult{err: err}, nil
		}
		if !p.retry && (attempt > 0 || p.choice.proxy != nil) {
			p.choice.startFallback()
		}
		start := time.Now()
		r, expired := p.dial(ctx, m, proxy, budget)
		if a := p.choice.audit; a != nil {
			if p.retry {
				a["udp_retry_ms"] = int(budget.Milliseconds())
				a["udp_retry_elapsed_ms"] = int(time.Since(start).Milliseconds())
				if r.err == nil {
					if r.backup {
						a["udp_parallel_won"] = 1
					} else {
						a["udp_retry_success"] = 1
					}
				}
			} else if attempt == 0 && p.choice.proxy == nil {
				a["udp_first_ms"] = int(r.elapsed)
			}
		}
		p.choice.attempted(r.proxy.Name(), r.elapsed, r.err)
		if r.err == nil {
			return r, nil
		}
		if ctx.Err() != nil {
			return udpDialResult{err: ctx.Err()}, nil
		}
		if tunnel.ShouldStopRetry(r.err) {
			return r, nil
		}
		last = r.err
		retry := false
		if p.expand && expired && isSmartDeadline(last) && !p.retry {
			p.prepare(ctx, m)
			key := streamKey{p.scope, routeID(proxy), C.UDP}
			retry = s.mediaTimeout(key, start, time.Now(), budget, time.Until(p.end), p.count == 0) && s.selected.Load() == "" && sameRecoveryMembers(members, s.GetProxies(false))
		}
		p.retry = retry
		if !isSmartDeadline(last) && !errors.Is(last, context.Canceled) {
			hard = last
			go s.recordConnectionStats(m.Clone(), proxy, nil, r.elapsed, 0, 0, 0, 0, 0, 0, nil, nil, last)
		}
	}
	if last == nil {
		last = errSmartNoEligible
	}
	return udpDialResult{err: last}, hard
}

func (s *Smart) ListenPacketContext(ctx context.Context, metadata *C.Metadata) (pc C.PacketConn, err error) {
	if s.fallback != nil && s.selected.Load() == "" {
		ctx, cancel := context.WithTimeout(ctx, C.DefaultUDPTimeout)
		defer cancel()
		return withSmartFallback(ctx, s, metadata, s.listenPrimary, s.fallback.group.ListenPacketContext)
	}
	return s.listenPrimary(ctx, metadata)
}
func (s *Smart) listenPrimary(ctx context.Context, metadata *C.Metadata) (pc C.PacketConn, err error) {
	var finalErr error

	if err := ctx.Err(); err != nil {
		return nil, err
	}
	members, pool := s.dialMembers(ctx, metadata, true, true)
	if len(pool) == 0 {
		return nil, errSmartNoEligible
	}
	proxies, pinned, keepPin, cached, _ := s.dialCandidates(ctx, metadata, pool, false)
	if len(proxies) == 0 {
		return nil, fmt.Errorf("smart group %q has no UDP candidate: %w", s.Name(), C.ErrNotSupport)
	}
	if !proxies[0].SupportUDP() {
		return nil, fmt.Errorf("smart proxy %q does not support UDP: %w", proxies[0].Name(), C.ErrNotSupport)
	}

	choice := s.externalChoice(ctx, metadata, pool, proxies, pinned && !keepPin, true)
	if choice.flowID != "" && statistic.SmartTrafficObservationEnabled() {
		choice.audit = s.routes(members).poolAudit(metadata, len(pool))
	}
	if choice.selection.Comparison != nil {
		defer func() {
			if err != nil {
				choice.record(s, metadata, nil, "", err)
			}
		}()
	}
	if s.externalChoiceCurrent(choice, members) {
		attempt, stop := context.WithTimeout(ctx, externalBudget(ctx))
		start := time.Now()
		s.notePrimaryAttempt(ctx, choice.proxy)
		pc, err := listenSmartPacket(attempt, choice.proxy, metadata.Clone())
		stop()
		elapsed := time.Since(start).Milliseconds()
		choice.attempted(choice.proxy.Name(), elapsed, err)
		if err == nil && ctx.Err() == nil && s.acceptExternal(&choice, metadata, members, pc) {
			if choice.selection.Comparison != nil {
				choice.selection.Comparison.DeliveredEndpointID = routeID(choice.proxy)
			}
			delivery := choice.record(s, metadata, pc, choice.proxy.Name(), nil)
			s.onDialSuccess()
			return s.wrapPacketConn(pc, choice.proxy, metadata, elapsed, nil, delivery), nil
		}
		if pc != nil {
			_ = pc.Close()
		}
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
		if tunnel.ShouldStopRetry(err) {
			return nil, err
		}
		if current := s.GetProxies(false); !sameRecoveryMembers(current, members) || s.selected.Load() != "" {
			choice.record(s, metadata, nil, "", errSmartRouteChanged)
			choice = smartExternalChoice{}
			members, pool = s.dialMembers(ctx, metadata, false, true)
			if len(pool) == 0 {
				return nil, errSmartNoEligible
			}
			proxies, pinned, keepPin, cached, _ = s.dialCandidates(ctx, metadata, pool, false)
			if len(proxies) == 0 || !proxies[0].SupportUDP() {
				return nil, fmt.Errorf("smart group %q has no UDP candidate: %w", s.Name(), C.ErrNotSupport)
			}
		} else {
			proxies = choice.withoutPreferred(proxies)
			finalErr = err
			if finalErr == nil {
				finalErr = errSmartRouteChanged
			}
		}
	} else if choice.proxy != nil {
		choice.preferredOutcome = "preferred_stale"
		choice.proxy = nil
	}

	fixed := pinned && len(cached) == 0
	if fixed {
		cached, _ = s.store.GetUnwrapResult(s.Name(), s.configName, s.unwrapKey(metadata))
	}
	plan := udpDialPlan{group: s, choice: &choice, native: proxies, pool: pool}
	if !fixed && !keepPin && s.adaptive == nil && s.selected.Load() == "" && !s.isBackup(ctx) {
		plan.scope = streamScope(metadata)
	}
	if plan.scope != "" {
		if _, ok := ctx.Deadline(); !ok {
			var cancel context.CancelFunc
			ctx, cancel = context.WithTimeout(ctx, C.DefaultUDPTimeout)
			defer cancel()
		}
		plan.expand = len(pool) > 1
		if plan.expand {

			plan.primary = choice.proxy
		}
	}
	if !plan.expand && len(proxies) > maxSelected {
		plan.native = proxies[:maxSelected]
	}
	if !plan.expand && len(proxies) == 1 && choice.proxy == nil && s.fallback == nil && !s.isBackup(ctx) {
		plan.repeats = maxRetries - 1
	}
	result, dialErr := plan.run(ctx, metadata, members, finalErr)
	if result.err == nil {
		proxy := result.proxy
		var winner []string
		// A probationary socket is not yet a delivered route. Do not
		// publish it as a cached winner until reply evidence clears the restriction.
		trial := false
		if !fixed && !keepPin && s.adaptive == nil && metadata.Type != C.INNER && streamScope(metadata) == "" {
			v, _ := s.streams().Get(streamKey{"udp:" + businessScope(metadata), routeID(proxy), C.UDP})
			trial = v.silence.restricted(time.Now())
		}
		if trial && choice.audit != nil {
			choice.audit["udp_path_trial"] = 1
		}
		if !keepPin && !trial {
			winner = s.adoptWinner(ctx, metadata, proxy, cached, members, smartPrioritySelection{}, fixed)
		}
		s.onDialSuccess()
		if choice.selection.Comparison != nil {
			choice.selection.Comparison.DeliveredEndpointID = routeID(proxy)
		}
		delivery := choice.record(s, metadata, result.pc, proxy.Name(), nil)
		return s.wrapPacketConn(result.pc, proxy, metadata, result.elapsed, winner, delivery), nil
	}
	if dialErr != nil {
		if !fixed && !keepPin && ctx.Err() == nil && s.selected.Load() == "" && sameRecoveryMembers(members, s.GetProxies(false)) {
			s.store.InvalidateUnwrapResult(s.Name(), s.configName, s.unwrapKey(metadata), cached)
		}
		s.groupDialFailed(proxies, dialErr, s.healthCheck)
	}
	return nil, result.err
}

func listenSmartPacket(ctx context.Context, proxy C.Proxy, m *C.Metadata) (C.PacketConn, error) {
	pc, err := proxy.ListenPacketContext(ctx, m)
	// 部分出站在子预算耗尽后仍会返回 socket，必须先检查期限再交付。
	if ctx.Err() != nil {
		err = ctx.Err()
	}
	if err != nil {
		if pc != nil {
			_ = pc.Close()
		}
		return nil, err
	}
	if pc == nil {
		return nil, io.ErrUnexpectedEOF
	}
	return pc, nil
}

// Race socket setup only. Payload is sent once, after the coordinator
// accepts a socket. Each adapter may resolve its own copy of the target.
type udpDialResult struct {
	proxy   C.Proxy
	pc      C.PacketConn
	meta    *C.Metadata
	elapsed int64
	err     error
	backup  bool
}

func (s *Smart) raceMediaRetry(ctx context.Context, m *C.Metadata, first, spare C.Proxy, timeout time.Duration, end time.Time, choice *smartExternalChoice) (udpDialResult, bool) {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	results := make(chan udpDialResult)
	launch := func(p C.Proxy, budget time.Duration, backup bool) {
		meta := m.Clone()
		dial, stop := context.WithTimeout(ctx, budget)
		go func() {
			defer stop()
			start := time.Now()
			pc, err := listenSmartPacket(dial, p, meta)
			r := udpDialResult{p, pc, meta, time.Since(start).Milliseconds(), err, backup}
			select {
			case results <- r:
			case <-ctx.Done():
				if pc != nil {
					_ = pc.Close()
				}
			}
		}()
	}
	launch(first, timeout, false)
	timer := time.NewTimer(300 * time.Millisecond)
	defer timer.Stop()
	launched := false
	var primary udpDialResult
	for pending := 1; pending > 0; {
		select {
		case <-ctx.Done():
			return udpDialResult{proxy: first, err: ctx.Err()}, launched
		case <-timer.C:
			budget := mediaReserveBudget(time.Until(end), false)
			if budget <= 0 || ctx.Err() != nil {
				continue
			}
			choice.startFallback()
			s.notePrimaryAttempt(ctx, spare)
			launch(spare, budget, true)
			launched = true
			pending++
		case r := <-results:
			pending--
			if ctx.Err() != nil {
				if r.pc != nil {
					_ = r.pc.Close()
				}
				return udpDialResult{proxy: first, err: ctx.Err()}, launched
			}
			if r.err == nil || tunnel.ShouldStopRetry(r.err) {
				return r, launched
			}
			if !r.backup {
				primary = r
			} else {
				if choice.audit != nil {
					choice.audit["udp_parallel_failed"] = 1
				}
				if isSmartDeadline(r.err) {
					now := time.Now()
					s.mediaTimeout(streamKey{streamScope(m), routeID(spare), C.UDP}, now.Add(-time.Duration(r.elapsed)*time.Millisecond), now, time.Duration(r.elapsed)*time.Millisecond, time.Until(end), false)
				} else if ctx.Err() == nil {
					go s.recordConnectionStats(r.meta, spare, nil, r.elapsed, 0, 0, 0, 0, 0, 0, nil, nil, r.err)
				}
			}
		}
	}
	return primary, launched
}
