package outboundgroup

import (
	"context"
	"sync"
	"time"

	"github.com/metacubex/mihomo/common/contextutils"
	"github.com/metacubex/mihomo/common/utils"
	"github.com/metacubex/mihomo/component/smart"
	C "github.com/metacubex/mihomo/constant"
)

const recoveryPreviewHeadStart = 50 * time.Millisecond

type smartRecoveryEpisode struct {
	key           smartFloodKey
	failed        string
	started       time.Time
	members       []C.Proxy
	batches       uint64
	pending       *smartRecoveryBatch
	lastRecovered *smartRecoveryBatch
}

type smartRecoveryPreview struct {
	ctx    context.Context
	cancel context.CancelFunc
	done   chan struct{}
}

type smartRecoveryOffer struct {
	preview *smartRecoveryPreview
	result  smartRecoveryDial
	publish func() bool
	handled chan struct{}
}

type smartURLPreviewer interface {
	PreviewURLTest(context.Context, string, utils.IntRanges[uint16]) func() bool
}

func (s *Smart) recoveryBatchForDial(key smartFloodKey, failed string) *smartRecoveryBatch {
	if batch := s.healthRecoveryBatch.Load(); batch != nil && batch.matches(key, failed) {
		return batch
	}
	s.healthRecoveryMu.Lock()
	defer s.healthRecoveryMu.Unlock()
	if batch := s.healthRecoveryBatch.Load(); batch != nil && batch.matches(key, failed) {
		return batch
	}
	if episode := s.recoveryEpisode; episode != nil && episode.key == key && episode.failed == failed {
		if episode.lastRecovered != nil && time.Since(s.healthRecoverySince) < C.DefaultTCPTimeout {
			return episode.lastRecovered
		}
		return episode.pending
	}
	return nil
}

func (s *Smart) finishRecoveryEpisode(key smartFloodKey, started time.Time) {
	s.healthRecoveryMu.Lock()
	defer s.healthRecoveryMu.Unlock()
	if episode := s.recoveryEpisode; episode != nil && episode.key == key && !started.Before(episode.started) {
		s.recoveryEpisode = nil
		if s.recoveryPreview != nil {
			s.recoveryPreview.cancel()
		}
	}
}

func (s *Smart) hasPendingPreview(batch *smartRecoveryBatch) bool {
	s.healthRecoveryMu.Lock()
	defer s.healthRecoveryMu.Unlock()
	return s.recoveryEpisode == batch.episode && batch.episode.pending == batch
}

func sameRecoveryMembers(a, b []C.Proxy) bool {
	return len(a) != 0 && len(a) == len(b) && &a[0] == &b[0]
}

func hasRecoveryHistory(p C.Proxy, url string) bool {
	history, ok := p.(interface{ HasSuccessfulTestForURL(string) bool })
	return ok && history.HasSuccessfulTestForURL(url)
}

// The preview includes the next ordinary cohort and can check additional
// known exits. Only an ordinary batch advances the recovery cursor.
func (s *Smart) previewRecoveryCohort(stale []C.Proxy) []C.Proxy {
	cursors := s.healthRecoveryCursor
	cohort := selectRecoveryCohort(stale, &cursors)
	names := make(map[string]bool, len(cohort))
	for _, p := range cohort {
		names[p.Name()] = true
	}
	limit := len(cohort) + maxSelected/2
	for _, p := range stale {
		if len(cohort) == limit {
			break
		}
		if _, ok := p.(smartURLPreviewer); ok && !names[p.Name()] && hasRecoveryHistory(p, s.testUrl) {
			names[p.Name()] = true
			cohort = append(cohort, p)
		}
	}
	return cohort
}

func (s *Smart) startRecoveryPreview(demand context.Context, metadata *C.Metadata, batch *smartRecoveryBatch, offers chan<- smartRecoveryOffer) <-chan struct{} {
	deadline, bounded := demand.Deadline()
	if !bounded || demand.Err() != nil {
		return nil
	}
	s.healthRecoveryMu.Lock()
	defer s.healthRecoveryMu.Unlock()
	if s.recoveryEpisode != batch.episode || batch.episode.pending != batch || s.recoveryPreview != nil ||
		s.healthRecoveryBatch.Load() != nil || s.selected.Load() != "" || s.ctx.Err() != nil {
		return nil
	}
	members := s.GetProxies(false)
	if !sameRecoveryMembers(members, batch.members) {
		batch.episode.pending = nil
		return nil
	}
	expected, err := utils.NewUnsignedRanges[uint16](s.expectedStatus)
	if err != nil {
		return nil
	}
	budget := time.Until(deadline) / 2
	if limit := time.Duration(s.testTimeout) * time.Millisecond; budget > limit {
		budget = limit
	}
	stale := s.staleRecoveryMembers(metadata, members, batch.failed)
	if len(stale) == 0 || budget <= 0 {
		return nil
	}
	cohort := s.previewRecoveryCohort(stale)
	hasKnownExit := false
	for _, p := range cohort {
		if _, ok := p.(smartURLPreviewer); ok && hasRecoveryHistory(p, s.testUrl) {
			hasKnownExit = true
			break
		}
	}
	if !hasKnownExit {
		return nil
	}
	ctx, cancel := context.WithTimeout(demand, budget)
	preview := &smartRecoveryPreview{ctx, cancel, make(chan struct{})}
	s.recoveryPreview = preview
	batch.episode.pending = nil
	target := metadata.Clone()
	go func() {
		stop := contextutils.AfterFunc(s.ctx, cancel)
		defer stop()
		defer func() {
			cancel()
			s.healthRecoveryMu.Lock()
			s.recoveryPreview = nil
			close(preview.done)
			s.healthRecoveryMu.Unlock()
		}()
		s.runRecoveryPreview(preview, target, cohort, expected, offers)
	}()
	return preview.done
}

func (s *Smart) runRecoveryPreview(preview *smartRecoveryPreview, target *C.Metadata, cohort []C.Proxy, expected utils.IntRanges[uint16], offers chan<- smartRecoveryOffer) {
	var known, other []C.Proxy
	for _, p := range cohort {
		if _, ok := p.(smartURLPreviewer); !ok {
			continue
		}
		if hasRecoveryHistory(p, s.testUrl) {
			known = append(known, p)
		} else {
			other = append(other, p)
		}
	}
	deadline, _ := preview.ctx.Deadline()
	if len(known) == 0 || len(other) == 0 || time.Until(deadline) < 2*recoveryPreviewHeadStart {
		s.runRecoveryPreviewWave(preview, target, append(known, other...), expected, offers)
		return
	}
	firstDone := make(chan struct{})
	go func() {
		defer close(firstDone)
		s.runRecoveryPreviewWave(preview, target, known, expected, offers)
	}()
	timer := time.NewTimer(recoveryPreviewHeadStart)
	defer timer.Stop()
	select {
	case <-preview.ctx.Done():
	case <-timer.C:
	case <-firstDone:
	}
	if preview.ctx.Err() == nil {
		s.runRecoveryPreviewWave(preview, target, other, expected, offers)
	}
	<-firstDone
}

func (s *Smart) runRecoveryPreviewWave(preview *smartRecoveryPreview, target *C.Metadata, cohort []C.Proxy, expected utils.IntRanges[uint16], offers chan<- smartRecoveryOffer) {
	type measurement struct {
		proxy   C.Proxy
		publish func() bool
	}
	samples := make(chan measurement, len(cohort))
	var workers sync.WaitGroup
	for _, p := range cohort {
		p := p
		workers.Add(1)
		go func() {
			defer workers.Done()
			if preview.ctx.Err() != nil {
				return
			}
			if publish := p.(smartURLPreviewer).PreviewURLTest(preview.ctx, s.testUrl, expected); publish != nil {
				samples <- measurement{p, publish}
			}
		}()
	}
	go func() {
		workers.Wait()
		close(samples)
	}()
	for sample := range samples {
		if preview.ctx.Err() != nil {
			break
		}
		started := time.Now()
		conn, err := s.dialCandidate(preview.ctx, sample.proxy, target.Clone(), started)
		if err != nil {
			if conn != nil {
				_ = conn.Close()
			}
			continue
		}
		if conn == nil {
			continue
		}
		offer := smartRecoveryOffer{
			preview: preview,
			result:  smartRecoveryDial{proxy: sample.proxy, conn: conn, elapsed: time.Since(started).Milliseconds()},
			publish: sample.publish,
			handled: make(chan struct{}),
		}
		select {
		case offers <- offer:
			// Keep this preview registered until the dialer handles the offer.
			select {
			case <-offer.handled:
			case <-preview.ctx.Done():
			}
		case <-preview.ctx.Done():
			_ = conn.Close()
		}
	}
	workers.Wait()
}

func (s *Smart) acceptRecoveryPreview(ctx context.Context, metadata *C.Metadata, batch *smartRecoveryBatch, offer smartRecoveryOffer) bool {
	s.healthRecoveryMu.Lock()
	defer s.healthRecoveryMu.Unlock()
	defer close(offer.handled)
	if ctx.Err() != nil || offer.preview.ctx.Err() != nil || s.ctx.Err() != nil || s.selected.Load() != "" ||
		s.recoveryEpisode != batch.episode || s.recoveryPreview != offer.preview ||
		!sameRecoveryMembers(s.GetProxies(false), batch.members) {
		return false
	}
	name := offer.result.proxy.Name()
	blocked := s.store.GetBlockedNodes(s.Name(), s.configName)
	lookupTarget, extra := failLookupTargets(metadata, false)
	failed, targetBlocked := s.store.GetHostStatus(s.Name(), s.configName, lookupTarget, int(s.hostFailLimit.Load()), extra...)
	id := routeID(offer.result.proxy)
	failure := hostFailure(failed, name, id)
	if blocked[id] || s.downloadCooling(metadata, id) || (failure != 0 && (!targetBlocked || failure == 1)) ||
		s.exitWatch.Defer(metadata.WildcardTarget, id, time.Now(), smart.ProbeTimeout) || !offer.publish() {
		return false
	}
	offer.preview.cancel()
	return true
}
