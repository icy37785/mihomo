package outboundgroup

import (
	"context"
	"errors"
	"sync"
	"time"

	"github.com/metacubex/mihomo/adapter/outbound"
	"github.com/metacubex/mihomo/common/utils"
	"github.com/metacubex/mihomo/component/smart"
	C "github.com/metacubex/mihomo/constant"
	"github.com/metacubex/mihomo/tunnel"
)

func onlyHTTPConnectServerErrors(err error) bool {
	return allSmartDialErrors(err, func(err error) bool {
		_, ok := err.(*outbound.HTTPConnectServerError)
		return ok
	})
}

func onlySmartDeadlineErrors(err error) bool {
	return allSmartDialErrors(err, isSmartDeadline)
}

func allSmartDialErrors(err error, match func(error) bool) bool {
	switch e := err.(type) {
	case interface{ Unwrap() []error }:
		children := e.Unwrap()
		for _, child := range children {
			if !allSmartDialErrors(child, match) {
				return false
			}
		}
		return len(children) != 0
	default:
		cause := errors.Unwrap(err)
		if cause != nil {
			return allSmartDialErrors(cause, match)
		}
		return err != nil && match(err)
	}
}

func (s *Smart) dialCohortHealthy(proxies []C.Proxy) bool {
	expected, err := utils.NewUnsignedRanges[uint16](s.expectedStatus)
	if err != nil || s.testUrl == "" || len(proxies) == 0 {
		return false
	}
	ctx, cancel := context.WithTimeout(s.ctx, time.Duration(s.testTimeout)*time.Millisecond)
	defer cancel()

	seen := make(map[*outbound.Http]struct{}, len(proxies))
	cohort := make([]C.Proxy, 0, len(proxies))
	for _, p := range proxies {
		httpProxy, ok := p.Adapter().(*outbound.Http)
		if !ok {
			return false
		}
		if _, ok := seen[httpProxy]; !ok {
			seen[httpProxy] = struct{}{}
			cohort = append(cohort, p)
		}
	}
	for start := 0; start < len(cohort); start += parallelDials {
		end := start + parallelDials
		if end > len(cohort) {
			end = len(cohort)
		}
		batch := cohort[start:end]
		results := make(chan bool, len(batch))
		for _, p := range batch {
			p := p
			go func() {
				_, err := p.URLTest(ctx, s.testUrl, expected)
				results <- err == nil && p.AliveForTestUrl(s.testUrl)
			}()
		}
		healthy := true
		for range batch {
			if !<-results {
				healthy = false
			}
		}
		if !healthy || ctx.Err() != nil {
			return false
		}
	}
	return ctx.Err() == nil
}

type smartRecoveredExit struct {
	key     smartFloodKey
	failed  string
	name    string
	expires time.Time
}

type smartRecoveryBatch struct {
	key       smartFloodKey
	failed    string
	recovered chan struct{}
	done      chan struct{}
}

func (b *smartRecoveryBatch) matches(key smartFloodKey, failed string) bool {
	return b.key == key && b.failed == failed
}

func (s *Smart) preferRecoveredExit(metadata *C.Metadata, proxies []C.Proxy) {
	recovered := s.recoveredExit.Load()
	if recovered == nil || len(proxies) < 2 || proxies[0].Name() != recovered.failed ||
		!time.Now().Before(recovered.expires) || s.floodKey(metadata) != recovered.key {
		return
	}
	for i := 1; i < len(proxies); i++ {
		if proxies[i].Name() == recovered.name && proxies[i].AliveForTestUrl(s.testUrl) {
			p := proxies[i]
			copy(proxies[1:i+1], proxies[:i])
			proxies[0] = p
			return
		}
	}
}

// Start a bounded check for backups marked down by earlier health checks.
func (s *Smart) recheckStaleAlternatives(metadata *C.Metadata, failed string, dialStarted time.Time) {
	s.healthRecoveryMu.Lock()
	defer s.healthRecoveryMu.Unlock()
	if s.testUrl == "" || s.testTimeout <= 0 || s.ctx.Err() != nil || s.selected.Load() != "" ||
		!s.healthRecoverySince.Before(dialStarted) || !s.healthRecovery.CompareAndSwap(false, true) {
		return
	}
	target := metadata.Clone()
	batch := &smartRecoveryBatch{key: s.floodKey(target), failed: failed, recovered: make(chan struct{}), done: make(chan struct{})}
	s.healthRecoverySince = time.Now()
	s.healthRecoveryBatch.Store(batch)
	go func() {
		defer func() {
			s.healthRecoveryMu.Lock()
			defer s.healthRecoveryMu.Unlock()
			close(batch.done)
			s.healthRecoveryBatch.Store(nil)
			s.healthRecovery.Store(false)
		}()
		s.checkStaleAlternatives(target, batch)
	}()
}

func (s *Smart) waitForHealthRecovery() {
	s.healthRecoveryMu.Lock()
	batch := s.healthRecoveryBatch.Load()
	s.healthRecoveryMu.Unlock()
	if batch != nil {
		<-batch.done
	}
}

func (s *Smart) checkStaleAlternatives(metadata *C.Metadata, batch *smartRecoveryBatch) {
	expected, err := utils.NewUnsignedRanges[uint16](s.expectedStatus)
	if err != nil || s.selected.Load() != "" {
		return
	}
	blocked := s.store.GetBlockedNodes(s.Name(), s.configName)
	lookupTarget, extra := failLookupTargets(metadata, false)
	failedNodes, targetBlocked := s.store.GetHostStatus(s.Name(), s.configName, lookupTarget, int(s.hostFailLimit.Load()), extra...)
	now := time.Now()
	var cohort []C.Proxy
	for _, p := range s.GetProxies(false) {
		name := p.Name()
		if name == batch.failed || blocked[name] || (failedNodes[name] != 0 && (!targetBlocked || failedNodes[name] == 1)) ||
			s.exitWatch.Defer(metadata.WildcardTarget, name, now, smart.ProbeTimeout) {
			continue
		}
		if p.AliveForTestUrl(s.testUrl) {
			return
		}
		cohort = append(cohort, p)
	}
	if len(cohort) == 0 || s.ctx.Err() != nil || s.selected.Load() != "" {
		return
	}
	cohort = selectRecoveryCohort(cohort, &s.healthRecoveryCursor)
	ctx, cancel := context.WithTimeout(s.ctx, time.Duration(s.testTimeout)*time.Millisecond)
	defer cancel()
	var wg sync.WaitGroup
	var reportRecovered sync.Once
	for _, p := range cohort {
		p := p
		wg.Add(1)
		go func() {
			defer wg.Done()
			_, err := p.URLTest(ctx, s.testUrl, expected)
			if err == nil && ctx.Err() == nil && p.AliveForTestUrl(s.testUrl) {
				reportRecovered.Do(func() {
					s.recoveredExit.Store(&smartRecoveredExit{
						key: batch.key, failed: batch.failed, name: p.Name(),
						expires: time.Now().Add(C.DefaultTCPTimeout),
					})
					close(batch.recovered)
				})
			}
		}()
	}
	wg.Wait()
}

func selectRecoveryCohort(all []C.Proxy, cursors *[maxSelected]int) []C.Proxy {
	stripes := len(all)
	if stripes > len(cursors) {
		stripes = len(cursors)
	}
	cohort := make([]C.Proxy, 0, stripes)
	for i := 0; i < stripes; i++ {
		start, end := i*len(all)/stripes, (i+1)*len(all)/stripes
		offset := cursors[i] % (end - start)
		if i%2 == 0 {
			cohort = append(cohort, all[start+offset])
		} else {
			cohort = append(cohort, all[end-1-offset])
		}
		cursors[i] = (offset + 1) % (end - start)
	}
	return cohort
}

type smartRecoveryDial struct {
	proxy   C.Proxy
	conn    C.Conn
	elapsed int64
	err     error
}

func (s *Smart) dialWhileRecovering(ctx context.Context, metadata *C.Metadata, primary C.Proxy, start time.Time, batch *smartRecoveryBatch) (smartRecoveryDial, C.Proxy, error) {
	child, cancel := context.WithCancel(ctx)
	defer cancel()
	results := make(chan smartRecoveryDial)
	launch := func(p C.Proxy, target *C.Metadata) {
		go func() {
			conn, elapsed, err := s.singleDialContext(child, p, target, start)
			select {
			case results <- smartRecoveryDial{p, conn, elapsed, err}:
			case <-child.Done():
				if conn != nil {
					_ = conn.Close()
				}
			}
		}()
	}
	launch(primary, metadata.Clone())
	pending := 1
	recovered, done := batch.recovered, batch.done
	var backup C.Proxy
	var primaryError, backupError error
	for pending != 0 || recovered != nil {
		select {
		case <-ctx.Done():
			return smartRecoveryDial{err: ctx.Err()}, backup, backupError
		case result := <-results:
			pending--
			if result.err == nil {
				return result, backup, backupError
			}
			if result.proxy.Name() == primary.Name() {
				if errors.Is(result.err, context.Canceled) || tunnel.ShouldStopRetry(result.err) {
					return result, backup, backupError
				}
				primaryError = result.err
			} else {
				backupError = result.err
			}
		case <-done:
			done = nil
			select {
			case <-batch.recovered:
			default:
				recovered = nil
			}
		case <-recovered:
			recovered, done = nil, nil
			if s.selected.Load() != "" || s.ctx.Err() != nil || ctx.Err() != nil {
				continue
			}
			target := metadata.Clone()
			candidates, _, _ := s.selectProxies(target, s.GetProxies(false))
			for _, p := range candidates {
				if p.Name() != primary.Name() && p.AliveForTestUrl(s.testUrl) {
					backup = p
					launch(p, target)
					pending++
					break
				}
			}
		}
	}
	if primaryError == nil || backupError == nil {
		if primaryError == nil {
			primaryError = backupError
		}
		return smartRecoveryDial{err: primaryError}, backup, backupError
	}
	return smartRecoveryDial{err: errors.Join(primaryError, backupError)}, backup, backupError
}
