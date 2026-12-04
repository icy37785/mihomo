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
)

func onlyHTTPConnectServerErrors(err error) bool {
	switch e := err.(type) {
	case *outbound.HTTPConnectServerError:
		return true
	case interface{ Unwrap() []error }:
		children := e.Unwrap()
		for _, child := range children {
			if !onlyHTTPConnectServerErrors(child) {
				return false
			}
		}
		return len(children) != 0
	default:
		cause := errors.Unwrap(err)
		return cause != nil && onlyHTTPConnectServerErrors(cause)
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
func (s *Smart) recheckStaleAlternatives(metadata *C.Metadata, failed string) {
	if s.testUrl == "" || s.testTimeout <= 0 || s.ctx.Err() != nil || s.selected.Load() != "" ||
		!s.healthRecovery.CompareAndSwap(false, true) {
		return
	}
	target := metadata.Clone()
	go func() {
		defer s.healthRecovery.Store(false)
		s.checkStaleAlternatives(target, failed)
	}()
}

func (s *Smart) checkStaleAlternatives(metadata *C.Metadata, failed string) {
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
		if name == failed || blocked[name] || (failedNodes[name] != 0 && (!targetBlocked || failedNodes[name] == 1)) ||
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
	start := int(s.healthRecoveryCursor % uint64(len(cohort)))
	s.healthRecoveryCursor += parallelDials
	ctx, cancel := context.WithTimeout(s.ctx, time.Duration(s.testTimeout)*time.Millisecond)
	defer cancel()
	var wg sync.WaitGroup
	var reportRecovered sync.Once
	for i := 0; i < parallelDials && i < len(cohort); i++ {
		p := cohort[(start+i)%len(cohort)]
		wg.Add(1)
		go func() {
			defer wg.Done()
			_, err := p.URLTest(ctx, s.testUrl, expected)
			if err == nil && ctx.Err() == nil && p.AliveForTestUrl(s.testUrl) {
				reportRecovered.Do(func() {
					s.recoveredExit.Store(&smartRecoveredExit{
						key: s.floodKey(metadata), failed: failed, name: p.Name(),
						expires: time.Now().Add(C.DefaultTCPTimeout),
					})
				})
			}
		}()
	}
	wg.Wait()
}
