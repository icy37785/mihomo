package outboundgroup

import (
	"context"
	"errors"
	"net/netip"
	"sync"
	"time"

	"github.com/metacubex/mihomo/component/smartexternal"
	C "github.com/metacubex/mihomo/constant"
	"github.com/metacubex/mihomo/tunnel"
)

// First dials never queue. Above the burst threshold, only overlapping
// backup dials need a slot shared by this source and business.
type tcpRaceKey struct {
	source   netip.Addr
	business string
}
type tcpRaceLoad struct {
	mu     sync.Mutex
	active map[tcpRaceKey]*tcpRaceGroup
}

type tcpRaceGroup struct {
	count int
	slots chan struct{}
}

const busyBackupSlots = 2

func (l *tcpRaceLoad) enter(m *C.Metadata) (chan struct{}, func()) {
	if !m.SrcIP.IsValid() || m.Type == C.INNER {
		return nil, func() {}
	}
	k := tcpRaceKey{m.SrcIP.Unmap(), businessScope(m)}
	l.mu.Lock()
	if l.active == nil {
		l.active = make(map[tcpRaceKey]*tcpRaceGroup)
	}
	g := l.active[k]
	if g == nil {
		g = &tcpRaceGroup{}
		l.active[k] = g
	}
	g.count++
	var slots chan struct{}
	if g.count > 8 {
		if g.slots == nil {
			g.slots = make(chan struct{}, busyBackupSlots)
		}
		slots = g.slots
	}
	l.mu.Unlock()
	return slots, func() {
		l.mu.Lock()
		g.count--
		if g.count == 0 {
			delete(l.active, k)
		}
		l.mu.Unlock()
	}
}

type smartTCPDialOutcome struct {
	smartRecoveryDial
	attempted []C.Proxy
	failures  []error
}

type smartTCPDialStage struct {
	begin, end int
	reserve    func() []C.Proxy
	wait       time.Duration
}

func (s *Smart) tcpDialStages(ctx context.Context, metadata *C.Metadata, proxies []C.Proxy, pinned, priority bool) []smartTCPDialStage {
	var stages []smartTCPDialStage
	if priority {
		stages = s.priorityDialStages(proxies)
	} else {
		for i := 0; i < maxRetries; i++ {
			begin, end := smartDialBatchBounds(len(proxies), i, pinned)
			if begin == end {
				break
			}
			stages = append(stages, smartTCPDialStage{begin: begin, end: end})
			if end == len(proxies) && (pinned || len(proxies) > 1) {
				break
			}
		}
	}
	if pinned || len(proxies) == 1 || len(stages) < 2 {
		return stages
	}
	deadline, _ := ctx.Deadline()
	maxWait := time.Until(deadline) / 2 / time.Duration(len(stages)-1)
	if maxWait > 350*time.Millisecond {
		maxWait = 350 * time.Millisecond
	}
	for i := range stages[:len(stages)-1] {
		stage := &stages[i]
		for _, p := range proxies[stage.begin:stage.end] {
			estimate := s.getHistoryConnectStats(metadata, p)
			if estimate <= 0 {
				if delay := p.LastDelayForTestUrl(s.testUrl); delay != 0 && delay != 65535 {
					estimate = int64(delay)
				}
			}
			if estimate > 0 {
				wait := time.Duration(float64(estimate)*connectThreshold) * time.Millisecond
				if wait > stage.wait {
					stage.wait = wait
				}
			}
		}
		if stage.wait <= 0 || stage.wait > maxWait {
			stage.wait = maxWait
		}
	}
	return stages
}

func (s *Smart) timeCachedStages(ctx context.Context, m *C.Metadata, proxies []C.Proxy, stages []smartTCPDialStage) {
	for i := 0; i+1 < len(stages); i++ {
		stages[i].wait = s.cachedStageWait(ctx, m, proxies[stages[i].begin], i == 0)
	}
}

func (s *Smart) cachedStageWait(ctx context.Context, m *C.Metadata, p C.Proxy, first bool) time.Duration {
	var wait time.Duration
	if first {
		wait = s.hedgeDelay(m, p)
	} else {
		wait = s.dialTimeout(m, p, 200*time.Millisecond)
		if wait < 75*time.Millisecond {
			wait = 75 * time.Millisecond
		}
	}
	if deadline, ok := ctx.Deadline(); ok && wait > time.Until(deadline)/2 {
		wait = time.Until(deadline) / 2
	}
	return wait
}

var errSmartRouteChanged = errors.New("smart route changed during dial")

func (s *Smart) raceTCPDial(ctx context.Context, metadata *C.Metadata, members, pool, proxies []C.Proxy, stages []smartTCPDialStage, stagger bool, choice *smartExternalChoice) (outcome smartTCPDialOutcome) {
	dialStarted := time.Now()
	var firstPending C.Proxy
	if choice.proxy != nil {
		// 首选只获得先行时间，不缩短它的连接期限。普通候选仍按原批次启动。
		wait := s.dialTimeout(metadata, choice.proxy, externalBudget(ctx))
		if cmp := choice.selection.Comparison; cmp != nil && cmp.Trial {
			deadline, _ := ctx.Deadline()
			cmp.TCPWait = smartexternal.Default.PlanTCPTrial(choice.selection, choice.proxy.Name(), time.Now())
			wait = cmp.TCPWait.Limit(time.Until(deadline) / 2)
		} else if choice.calibration.HeadStartFactor > 0 {
			wait = time.Duration(float64(wait) * choice.calibration.HeadStartFactor)
		}
		proxies = append([]C.Proxy{choice.proxy}, proxies...)
		for i := range stages {
			stages[i].begin++
			stages[i].end++
		}
		stages = append([]smartTCPDialStage{{end: 1, wait: wait}}, stages...)
	}
	if len(stages) == 0 {
		outcome.err = C.ErrNotSupport
		return
	}
	slots, leave := s.races.enter(metadata)
	busy := slots != nil
	defer leave()
	if busy && choice.audit != nil {
		choice.audit["limited_race"] = 1
	}
	child, cancel := context.WithCancelCause(ctx)
	results := make(chan smartRecoveryDial)
	defer cancel(nil)
	var retry <-chan time.Time
	if deadline, ok := ctx.Deadline(); ok && metadata.SmartAttempt == 1 && metadata.Type != C.INNER && s.fallback == nil && !s.isBackup(ctx) && s.selected.Load() == "" && len(pool) > 1 && time.Until(deadline) >= time.Second {
		timer := time.NewTimer(time.Until(deadline) * 3 / 5)
		defer timer.Stop()
		retry = timer.C
	}
	started := make([]bool, len(proxies))
	next, pending := 0, 0
	var timer *time.Timer
	var tick <-chan time.Time
	var revived <-chan struct{}
	var refresh func() []C.Proxy
	checked := false
	defer func() {
		if timer != nil {
			timer.Stop()
		}
	}()
	launch := func() {
		stage := stages[next]
		next++
		if timer != nil {
			timer.Stop()
			tick = nil
		}
		if stage.reserve != nil {
			more := stage.reserve()
			// A stale URL verdict can leave a healthy backup undiscovered until
			// the full deadline. Join one bounded check while the first dial lives.
			if len(more) == 0 && !checked && pending > 0 && len(proxies) == 1 && metadata.SmartAttempt > 0 && s.adaptive == nil && s.fallback == nil && !s.isBackup(ctx) && sameRecoveryMembers(members, pool) {
				checked = true
				if deadline, ok := ctx.Deadline(); ok && time.Until(deadline) > 500*time.Millisecond {
					name := proxies[0].Name()
					batch := s.recheckStaleAlternatives(metadata, name, dialStarted)
					if batch == nil {
						batch = s.healthRecoveryBatch.Load()
					}
					if batch != nil && batch.matches(s.floodKey(metadata), name) {
						revived, refresh = batch.recovered, stage.reserve
						if choice.audit != nil {
							choice.audit["recheck"] = 1
						}
					}
				}
			}
			stage.begin = len(proxies)
			proxies = append(proxies, more...)
			started = append(started, make([]bool, len(more))...)
			stage.end = len(proxies)
			// The lazy cache hedge is the last stage. Give its first alternative
			// a head start instead of opening both for every slow cache hit.
			if len(more) > 1 && next == len(stages) {
				stages = append(stages, smartTCPDialStage{begin: stage.begin + 1, end: stage.end})
				stage.end = stage.begin + 1
				stage.wait = s.cachedStageWait(ctx, metadata, more[0], false)
			}
		}
		if busy && stage.end-stage.begin > 1 {
			// Keep the remainder in its original position, including lazy reserves.
			rest := stage
			rest.begin++
			stages = append(stages, smartTCPDialStage{})
			copy(stages[next+1:], stages[next:])
			stages[next] = rest
			stage.end = rest.begin
		}
		for i := stage.begin; i < stage.end; i++ {
			if ctx.Err() != nil {
				break
			}
			p := proxies[i]
			if choice.selection.Comparison != nil && p.Name() != choice.selection.Comparison.PreferredNode {
				choice.startFallback()
			}
			target := metadata.Clone()
			if !started[i] {
				started[i] = true
				s.notePrimaryAttempt(ctx, p)
				outcome.attempted = append(outcome.attempted, p)
			}
			if len(outcome.attempted) == 1 {
				firstPending = p
			}
			pending++
			go func() {
				startDial := time.Now()
				conn, elapsed, err := s.singleDialContext(child, p, target, startDial)
				select {
				case results <- smartRecoveryDial{proxy: p, conn: conn, elapsed: elapsed, err: err, dialStart: startDial}:
				case <-child.Done():
					if conn != nil {
						_ = conn.Close()
					}
				}
			}()
		}
		if (stagger || choice.proxy != nil && next == 1) && next < len(stages) {
			if busy {
				if pending >= 2 {
					return
				}
				if stage.wait <= 0 {
					stage.wait = s.hedgeDelay(metadata, proxies[stage.begin])
				}
				if end, ok := ctx.Deadline(); ok && stage.wait > time.Until(end)/2 {
					stage.wait = time.Until(end) / 2
				}
			}
			timer = time.NewTimer(stage.wait)
			tick = timer.C
		}
	}
	var acquire chan struct{}
	var queued time.Time
	finishQueue := func() {
		if acquire != nil && choice.audit != nil {
			choice.audit["backup_queue_ms"] += int(time.Since(queued).Milliseconds())
		}
		acquire = nil
	}
	defer finishQueue()
	held := false
	release := func() {
		if held {
			<-slots
			held = false
		}
	}
	defer release()
	// Queue inside the result select so a primary completion or cancellation
	// can always make progress even when all speculative slots are occupied.
	requestBackup := func() {
		if busy && pending == 1 {
			acquire, queued = slots, time.Now()
		} else {
			launch()
		}
	}
	for pending != 0 || next < len(stages) {
		if ctx.Err() != nil {
			break
		}
		if pending == 0 {
			launch()
			if pending == 0 {
				continue
			}
		}
		select {
		case <-ctx.Done():
		case <-retry:
			retry = nil
			// A singleton can have several sequential retries of the same
			// path. Those stages do not represent fresh candidates.
			// A full race under load also has no free slot for queued paths.
			saturated := busy && (pending >= 2 || acquire != nil)
			if (saturated || next == len(stages) || len(proxies) == 1) && s.reserveFreshRetry(ctx, metadata, members, pool, outcome.attempted) {
				cancel(errSmartRetryBudget)
				outcome.err = errors.Join(errSmartRetryBudget, errors.Join(outcome.failures...))
				return
			}
		case <-revived:
			revived = nil
			if choice.audit != nil {
				choice.audit["revived"] = 1
			}
			stages = append(stages, smartTCPDialStage{reserve: refresh})
			requestBackup()
		case <-tick:
			tick = nil
			requestBackup()
		case acquire <- struct{}{}:
			held = true
			finishQueue()
			launch()
			if pending < 2 {
				release()
			}
		case result := <-results:
			pending--
			finishQueue()
			release()
			if firstPending != nil && firstPending.Name() == result.proxy.Name() {
				firstPending = nil
			}
			choice.attempted(result.proxy.Name(), result.elapsed, result.err)
			if choice.isExternal(result.proxy) && result.err == nil {
				if !s.acceptExternal(choice, metadata, members, result.conn) {
					_ = result.conn.Close()
					continue
				}
			}
			if result.err == nil {
				if ctx.Err() != nil {
					_ = result.conn.Close()
					break
				}
				outcome.smartRecoveryDial = result
				return
			}
			if ctx.Err() == nil && (tunnel.ShouldStopRetry(result.err) || errors.Is(result.err, context.Canceled) && !choice.isExternal(result.proxy)) {
				outcome.smartRecoveryDial = result
				return
			}
			if errors.Is(result.err, context.Canceled) || tunnel.ShouldStopRetry(result.err) {
				break
			}
			if ctx.Err() == nil && metadata.Type != C.INNER && s.selected.Load() == "" && sameRecoveryMembers(s.GetProxies(false), members) {
				s.businessHealth().record(members, result.proxy, dialStarted, false)
			}
			outcome.failures = append(outcome.failures, result.err)
			if busy && pending == 1 && tick == nil && stagger && next < len(stages) {
				requestBackup()
			}
		}
	}
	if err := ctx.Err(); err != nil {
		if errors.Is(err, context.Canceled) {
			outcome.err = err
			return
		}
		// Only charge a real deadline to the initial in-flight exit. A sibling
		// launched near the deadline has not had a full chance to connect.
		if firstPending != nil && time.Since(dialStarted) >= 500*time.Millisecond && metadata.Type != C.INNER && s.selected.Load() == "" && sameRecoveryMembers(s.GetProxies(false), members) {
			s.businessHealth().record(members, firstPending, dialStarted, false)
		}
		outcome.failures = append(outcome.failures, err)
	}
	outcome.err = errors.Join(outcome.failures...)
	return
}
