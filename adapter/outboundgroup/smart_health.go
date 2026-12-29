package outboundgroup

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"syscall"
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

func definiteRecoveryFailure(err error) bool {
	return allSmartDialErrors(err, func(err error) bool {
		_, httpError := err.(*outbound.HTTPConnectServerError)
		return httpError || errors.Is(err, syscall.ECONNREFUSED)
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
	members []C.Proxy
	failed  string
	name    string
	expires time.Time
}

type smartRecoveryBatch struct {
	key             smartFloodKey
	failed          string
	recovered       chan struct{}
	done            chan struct{}
	episode         *smartRecoveryEpisode
	previewAt       bool
	members         []C.Proxy
	previousPreview <-chan struct{}
}

func (b *smartRecoveryBatch) matches(key smartFloodKey, failed string) bool {
	return b.key == key && b.failed == failed
}

// preferRecoveredExit 在候选顺序里提升已恢复出口，返回是否实际改变了首选。
func (s *Smart) preferRecoveredExit(metadata *C.Metadata, proxies []C.Proxy) bool {
	recovered := s.recoveredExit.Load()
	if recovered == nil || len(proxies) < 2 || proxies[0].Name() != recovered.failed ||
		!time.Now().Before(recovered.expires) || s.floodKey(metadata) != recovered.key ||
		!sameRecoveryMembers(s.GetProxies(false), recovered.members) {
		return false
	}
	for i := 1; i < len(proxies); i++ {
		if proxies[i].Name() == recovered.name && !s.downloadCooling(metadata, routeID(proxies[i])) && proxies[i].AliveForTestUrl(s.testUrl) {
			p := proxies[i]
			copy(proxies[1:i+1], proxies[:i])
			proxies[0] = p
			return true
		}
	}
	return false
}

// Start a bounded check for backups marked down by earlier health checks.
func (s *Smart) recheckStaleAlternatives(metadata *C.Metadata, failed string, dialStarted time.Time) *smartRecoveryBatch {
	s.healthRecoveryMu.Lock()
	defer s.healthRecoveryMu.Unlock()
	if s.testUrl == "" || s.testTimeout <= 0 || s.ctx.Err() != nil || s.selected.Load() != "" ||
		!s.healthRecoverySince.Before(dialStarted) || !s.healthRecovery.CompareAndSwap(false, true) {
		return nil
	}
	target := metadata.Clone()
	members := s.GetProxies(false)
	batch := &smartRecoveryBatch{key: s.floodKey(target), failed: failed, recovered: make(chan struct{}), done: make(chan struct{})}
	s.healthRecoverySince = time.Now()
	if s.recoveryPreview != nil {
		s.recoveryPreview.cancel()
		batch.previousPreview = s.recoveryPreview.done
	}
	if s.recoveryEpisode == nil || s.recoveryEpisode.key != batch.key || s.recoveryEpisode.failed != failed ||
		!sameRecoveryMembers(s.recoveryEpisode.members, members) {
		if s.recoveryEpisode != nil && !sameRecoveryMembers(s.recoveryEpisode.members, members) {
			s.healthRecoveryCursor = [maxSelected]int{}
		}
		s.recoveryEpisode = &smartRecoveryEpisode{key: batch.key, failed: failed, started: s.healthRecoverySince, members: members}
	}
	batch.episode = s.recoveryEpisode
	batch.episode.pending = nil
	batch.episode.lastRecovered = nil
	s.healthRecoveryBatch.Store(batch)
	go func() {
		defer func() {
			s.healthRecoveryMu.Lock()
			defer s.healthRecoveryMu.Unlock()
			if s.recoveryEpisode == batch.episode {
				select {
				case <-batch.recovered:
					batch.episode.lastRecovered = batch
				default:
				}
			}
			close(batch.done)
			s.healthRecoveryBatch.Store(nil)
			s.healthRecovery.Store(false)
		}()
		s.checkStaleAlternatives(target, batch)
	}()
	return batch
}

func (s *Smart) waitForHealthRecovery() {
	s.healthRecoveryMu.Lock()
	batch := s.healthRecoveryBatch.Load()
	preview := s.recoveryPreview
	if preview != nil {
		preview.cancel()
	}
	s.healthRecoveryMu.Unlock()
	if batch != nil {
		<-batch.done
	}
	if preview != nil {
		<-preview.done
	}
}

func (s *Smart) staleRecoveryMembers(metadata *C.Metadata, members []C.Proxy, failed string) []C.Proxy {
	blocked := s.store.GetBlockedNodes(s.Name(), s.configName)
	lookupTarget, extra := failLookupTargets(metadata, false)
	failedNodes, targetBlocked := s.store.GetHostStatus(s.Name(), s.configName, lookupTarget, int(s.hostFailLimit.Load()), extra...)
	now := time.Now()
	var cohort []C.Proxy
	for _, p := range members {
		name := p.Name()
		id := routeID(p)
		failure := hostFailure(failedNodes, name, id)
		if name == failed || blocked[id] || s.downloadCooling(metadata, id) || (failure != 0 && (!targetBlocked || failure == 1)) ||
			s.exitWatch.Defer(metadata.WildcardTarget, id, now, smart.ProbeTimeout) {
			continue
		}
		if p.AliveForTestUrl(s.testUrl) {
			return nil
		}
		cohort = append(cohort, p)
	}
	return cohort
}

func (s *Smart) checkStaleAlternatives(metadata *C.Metadata, batch *smartRecoveryBatch) {
	if batch.previousPreview != nil {
		select {
		case <-batch.previousPreview:
		case <-s.ctx.Done():
			return
		}
	}
	expected, err := utils.NewUnsignedRanges[uint16](s.expectedStatus)
	if err != nil || s.ctx.Err() != nil || s.selected.Load() != "" {
		return
	}
	members := s.GetProxies(false)
	if !sameRecoveryMembers(members, batch.episode.members) {
		return
	}
	cohort := s.staleRecoveryMembers(metadata, members, batch.failed)
	if len(cohort) == 0 {
		return
	}
	s.healthRecoveryMu.Lock()
	batch.members = members
	cohort = selectRecoveryCohort(cohort, &s.healthRecoveryCursor)
	batch.episode.batches++
	batch.previewAt = batch.episode.batches&(batch.episode.batches+1) == 0
	s.healthRecoveryMu.Unlock()
	ctx, cancel := context.WithTimeout(s.ctx, time.Duration(s.testTimeout)*time.Millisecond)
	defer cancel()
	var wg sync.WaitGroup
	var reportRecovered sync.Once
	var inconclusive atomic.Bool
	for _, p := range cohort {
		p := p
		wg.Add(1)
		go func() {
			defer wg.Done()
			_, err := p.URLTest(ctx, s.testUrl, expected)
			if err == nil && ctx.Err() == nil && p.AliveForTestUrl(s.testUrl) && sameRecoveryMembers(s.GetProxies(false), members) && !s.downloadCooling(metadata, p.Name()) {
				reportRecovered.Do(func() {
					s.recoveredExit.Store(&smartRecoveredExit{
						key: batch.key, failed: batch.failed, name: p.Name(), members: members,
						expires: time.Now().Add(C.DefaultTCPTimeout),
					})
					close(batch.recovered)
				})
			} else if err != nil && !definiteRecoveryFailure(err) {
				inconclusive.Store(true)
			}
		}()
	}
	wg.Wait()
	s.healthRecoveryMu.Lock()
	defer s.healthRecoveryMu.Unlock()
	if batch.previewAt && s.recoveryEpisode == batch.episode && ctx.Err() == nil && !inconclusive.Load() &&
		sameRecoveryMembers(s.GetProxies(false), batch.members) {
		select {
		case <-batch.recovered:
		default:
			batch.episode.pending = batch
		}
	}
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
	dialStart time.Time
	proxy     C.Proxy
	conn      C.Conn
	elapsed   int64
	err       error
}

func (s *Smart) dialWhileRecovering(ctx context.Context, metadata *C.Metadata, primary C.Proxy, start time.Time, batch *smartRecoveryBatch) (smartRecoveryDial, C.Proxy, error) {
	child, cancel := context.WithCancel(ctx)
	defer cancel()
	results := make(chan smartRecoveryDial)
	launch := func(p C.Proxy, target *C.Metadata) {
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
	launch(primary, metadata.Clone())
	pending := 1
	recovered, done := batch.recovered, batch.done
	var previewTimer *time.Timer
	var previewTick <-chan time.Time
	var previewDone <-chan struct{}
	offers := make(chan smartRecoveryOffer)
	var backup C.Proxy
	var primaryError, backupError error
	for pending != 0 || recovered != nil || previewTick != nil || previewDone != nil {
		select {
		case <-ctx.Done():
			return smartRecoveryDial{err: errors.Join(ctx.Err(), primaryError, backupError)}, backup, backupError
		case result := <-results:
			pending--
			if result.err == nil {
				if ctx.Err() != nil {
					_ = result.conn.Close()
					continue
				}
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
			if deadline, ok := ctx.Deadline(); ok && s.hasPendingPreview(batch) {
				midpoint := start.Add(deadline.Sub(start) / 2)
				if time.Now().Before(midpoint) || time.Until(deadline)/2 >= time.Duration(s.testTimeout)*time.Millisecond {
					previewTimer = time.NewTimer(time.Until(midpoint))
					defer previewTimer.Stop()
					previewTick = previewTimer.C
				}
			}
		case <-previewTick:
			previewTick = nil
			previewDone = s.startRecoveryPreview(child, metadata, batch, offers)
		case <-previewDone:
			previewDone = nil
		case offer := <-offers:
			if s.acceptRecoveryPreview(ctx, metadata, batch, offer) {
				return offer.result, backup, backupError
			}
			_ = offer.result.conn.Close()
		case <-recovered:
			recovered, done = nil, nil
			if s.selected.Load() != "" || s.ctx.Err() != nil || ctx.Err() != nil {
				continue
			}
			target := metadata.Clone()
			members := s.GetProxies(false)
			if !sameRecoveryMembers(members, batch.members) {
				continue
			}
			candidates, _, _ := s.selectProxies(target, members)
			for _, p := range candidates {
				if routeID(p) != routeID(primary) && p.AliveForTestUrl(s.testUrl) && !s.downloadCooling(metadata, p.Name()) {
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
