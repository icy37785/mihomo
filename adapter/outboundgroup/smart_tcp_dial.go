package outboundgroup

import (
	"context"
	"errors"
	"time"

	"github.com/metacubex/mihomo/component/smartexternal"
	C "github.com/metacubex/mihomo/constant"
	"github.com/metacubex/mihomo/tunnel"
)

type smartTCPDialOutcome struct {
	smartRecoveryDial
	attempted []C.Proxy
	failures  []error
}

type smartTCPDialStage struct {
	begin, end int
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

var errSmartRouteChanged = errors.New("smart route changed during dial")

func (s *Smart) raceTCPDial(ctx context.Context, metadata *C.Metadata, members, proxies []C.Proxy, stages []smartTCPDialStage, stagger bool, choice *smartExternalChoice) (outcome smartTCPDialOutcome) {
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
	child, cancel := context.WithCancel(ctx)
	results := make(chan smartRecoveryDial)
	defer cancel()
	started := make([]bool, len(proxies))
	next, pending := 0, 0
	var timer *time.Timer
	var tick <-chan time.Time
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
			pending++
			go func() {
				conn, elapsed, err := s.singleDialContext(child, p, target, time.Now())
				select {
				case results <- smartRecoveryDial{proxy: p, conn: conn, elapsed: elapsed, err: err}:
				case <-child.Done():
					if conn != nil {
						_ = conn.Close()
					}
				}
			}()
		}
		if (stagger || choice.proxy != nil && next == 1) && next < len(stages) {
			timer = time.NewTimer(stage.wait)
			tick = timer.C
		}
	}
	for pending != 0 || next < len(stages) {
		if ctx.Err() != nil {
			break
		}
		if pending == 0 {
			launch()
		}
		select {
		case <-ctx.Done():
		case <-tick:
			launch()
		case result := <-results:
			pending--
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
			outcome.failures = append(outcome.failures, result.err)
		}
	}
	if err := ctx.Err(); err != nil {
		if errors.Is(err, context.Canceled) {
			outcome.err = err
			return
		}
		outcome.failures = append(outcome.failures, err)
	}
	outcome.err = errors.Join(outcome.failures...)
	return
}
