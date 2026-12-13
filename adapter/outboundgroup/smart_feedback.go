package outboundgroup

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net"
	"net/netip"
	"strings"
	"sync"
	"time"

	"github.com/metacubex/mihomo/common/atomic"
	"github.com/metacubex/mihomo/common/lru"
	"github.com/metacubex/mihomo/component/smart/lightgbm"
	"github.com/metacubex/mihomo/component/smartexternal"
	C "github.com/metacubex/mihomo/constant"
	"github.com/metacubex/mihomo/log"
	"github.com/metacubex/mihomo/tunnel/statistic"
	"golang.org/x/exp/slices"
)

func smartRequestPurpose(m *C.Metadata) string {
	if smartMediaScope(m) != "" {
		return "media"
	}
	host := m.ObservationHost
	if host == "" {
		host = m.RuleHost()
	}
	return lightgbm.RequestPurpose(host, m.DstPort)
}

// 仅保留已交付连接的归因信息，不持有快照、候选集合或在途请求。
type smartDelivery struct {
	FlowID            string  `json:"flow_id"`
	TrackerID         string  `json:"tracker_id"`
	ConfigurationID   string  `json:"configuration_id"`
	Network           string  `json:"network"`
	Purpose           string  `json:"request_purpose"`
	Node              string  `json:"node"`
	Route             string  `json:"route"`
	Outcome           string  `json:"outcome"`
	FirstResponseMS   *int64  `json:"first_response_ms,omitempty"`
	SustainedRate     float64 `json:"sustained_bytes_per_second,omitempty"`
	SelectionMS       int64   `json:"selection_elapsed_ms"`
	chain             C.Chain
	first             atomic.Int64
	peer              atomic.Pointer[netip.AddrPort]
	mixed             atomic.Bool
	readErr, writeErr *atomic.TypedValue[error]
	lastRate          float64
	rateSum           float64
	windows           int
}

func newSmartDelivery(d smartexternal.Decision, node string) *smartDelivery {
	return &smartDelivery{FlowID: d.FlowID, ConfigurationID: d.ConfigurationID, Network: d.Network, Purpose: d.RequestPurpose, Node: node, Route: d.WinnerRecheck, SelectionMS: *d.SelectionComparison.SelectionElapsedMillis, chain: d.Chains}
}

func (d *smartDelivery) firstResponse(ms int64) {
	if d != nil && ms >= 0 {
		d.first.CompareAndSwap(0, ms+1)
	}
}

// 同一个 UDP association 可能复用给多个目的地；混合流不用于用途校准。
func (d *smartDelivery) destination(addr net.Addr) {
	if d == nil || d.mixed.Load() {
		return
	}
	udp, ok := addr.(*net.UDPAddr)
	if !ok || udp == nil {
		d.mixed.Store(true)
		return
	}
	current := udp.AddrPort()
	if d.peer.Load() == nil {
		first := current
		d.peer.CompareAndSwap(nil, &first)
	}
	if !current.IsValid() || *d.peer.Load() != current {
		d.mixed.Store(true)
	}
}

func (d *smartDelivery) sample(rate float64, interrupted bool) {
	if interrupted {
		d.lastRate = 0
	}
	if rate <= 0 {
		return
	}
	if d.lastRate > 0 {
		// 至少两个连续完整窗口，取相邻窗口较小值，避免单次突发抬高奖励。
		if rate < d.lastRate {
			d.rateSum += rate
		} else {
			d.rateSum += d.lastRate
		}
		d.windows++
	}
	d.lastRate = rate
}

func (d *smartDelivery) finish(s *Smart, t statistic.Tracker) {
	info := t.Info()
	d.TrackerID = t.ID()
	err := d.readErr.Load()
	if err == nil || errors.Is(err, io.EOF) {
		err = d.writeErr.Load()
	}
	first := d.first.Load()
	switch {
	case s.ctx.Err() != nil || d.ConfigurationID != smartexternal.Default.Identity().ConfigurationID || s.selected.Load() != "":
		d.Outcome = "stale"
	case !slices.Equal(info.Chain, d.chain):
		d.Outcome = "chain_mismatch"
	case d.mixed.Load():
		d.Outcome = "mixed_destinations"
	case info.DownloadDegraded():
		d.Outcome = "degraded"
	case info.Metadata.SmartBlock == "degraded" || info.Metadata.SmartBlock == "blocked" || errors.Is(err, context.Canceled) || errors.Is(err, net.ErrClosed) || isSmartDeadline(err):
		d.Outcome = "canceled"
	case err != nil && !errors.Is(err, io.EOF):
		d.Outcome = "transport_error"
	case first == 0 || info.DownloadTotal.Load() == 0:
		d.Outcome = "unobserved"
	default:
		d.Outcome = "response"
		ms := first - 1
		d.FirstResponseMS = &ms
		if d.windows > 0 {
			d.SustainedRate = d.rateSum / float64(d.windows)
		}
	}
	s.feedback.record(d)
	if statistic.SmartTrafficObservationEnabled() {
		logSmartDecision(d)
	}
}

func logSmartDecision(event any) {
	data, err := json.Marshal(event)
	if err != nil {
		log.Warnln("[SmartDecision] encode event: %v", err)
		return
	}
	log.Debugln("[SmartDecision] %s", data)
}

const feedbackSamples = 20

func feedbackAverage(old, value float64, count uint64) float64 {
	// 初期取均值，随后每条新样本占 1/20，限制单条异常值的影响。
	if count > feedbackSamples {
		count = feedbackSamples
	}
	return old + (value-old)/float64(count)
}

type smartCalibration struct {
	TrialInterval   uint64  `json:"trial_interval"`
	HeadStartFactor float64 `json:"head_start_factor"`
	RewardFactor    float64 `json:"reward_factor"`
}

type smartResults struct {
	Responses uint64  `json:"responses"`
	Errors    uint64  `json:"errors"`
	Transfers uint64  `json:"transfers"`
	LatencyMS float64 `json:"response_ms"`
	Rate      float64 `json:"sustained_bytes_per_second"`
	last      time.Time
}

type smartFeedbackBucket struct {
	Native      smartResults     `json:"native"`
	Reward      smartResults     `json:"reward"`
	Trial       smartResults     `json:"trial"`
	Fallback    smartResults     `json:"fallback"`
	Calibration smartCalibration `json:"calibration"`
}

type smartFeedback struct {
	once    sync.Once
	buckets *lru.LruCache[string, smartFeedbackBucket]
}

const feedbackLifetime = 15 * time.Minute

func (f *smartFeedback) cache() *lru.LruCache[string, smartFeedbackBucket] {
	f.once.Do(func() {
		f.buckets = lru.New(lru.WithSize[string, smartFeedbackBucket](32), lru.WithAge[string, smartFeedbackBucket](int64(feedbackLifetime/time.Second)))
	})
	return f.buckets
}

func (f *smartFeedback) record(d *smartDelivery) {
	if d.Outcome != "response" && d.Outcome != "degraded" && d.Outcome != "transport_error" {
		return
	}
	now := time.Now()
	f.cache().Compute(d.ConfigurationID+"/"+d.Network+"/"+d.Purpose, func(b smartFeedbackBucket, _ bool) (smartFeedbackBucket, bool) {
		r := &b.Native
		switch d.Route {
		case "trial":
			r = &b.Trial
		case "relative_advantage":
			r = &b.Reward
		case "preferred_dial_fallback":
			r = &b.Fallback
		}
		if now.Sub(r.last) > feedbackLifetime {
			*r = smartResults{}
		}
		r.last = now
		if d.FirstResponseMS == nil {
			r.Errors++
			return b, false
		}
		r.Responses++
		r.LatencyMS = feedbackAverage(r.LatencyMS, float64(*d.FirstResponseMS+d.SelectionMS), r.Responses)
		if d.SustainedRate > 0 {
			r.Transfers++
			r.Rate = feedbackAverage(r.Rate, d.SustainedRate, r.Transfers)
		}
		return b, false
	})
}

// 只比较有足够近期交付样本的路径，不把未执行的原生排名当成反事实测量。
func (b smartFeedbackBucket) factors(purpose string, now time.Time) smartCalibration {
	c := smartCalibration{TrialInterval: 10, HeadStartFactor: 1, RewardFactor: 1}
	base := b.Native
	if base.Responses < feedbackSamples || now.Sub(base.last) > feedbackLifetime {
		return c
	}
	compare := func(r smartResults) int {
		if r.Responses < feedbackSamples || now.Sub(r.last) > feedbackLifetime {
			return 0
		}
		if float64(r.Errors)/float64(r.Responses+r.Errors) > float64(base.Errors)/float64(base.Responses+base.Errors)+.1 {
			return -1
		}
		if purpose == "download" || purpose == "media" {
			if base.Transfers < feedbackSamples || r.Transfers < feedbackSamples {
				return 0
			}
			if r.Rate < .8*base.Rate {
				return -1
			}
			if r.Rate > 1.25*base.Rate {
				return 1
			}
		} else if base.LatencyMS > 0 {
			if r.LatencyMS > 1.25*base.LatencyMS {
				return -1
			}
			if r.LatencyMS < .8*base.LatencyMS {
				return 1
			}
		}
		return 0
	}
	if compare(b.Reward) < 0 {
		c.RewardFactor = .5
		c.HeadStartFactor = .5
	}
	switch compare(b.Trial) {
	case -1:
		c.TrialInterval = 20
		c.HeadStartFactor = .5
	case 1:
		c.TrialInterval = 5
	}
	return c
}

func (f *smartFeedback) calibration(config, network, purpose string) smartCalibration {
	b, _ := f.cache().Get(config + "/" + network + "/" + purpose)
	return b.factors(purpose, time.Now())
}

func (f *smartFeedback) summary() map[string]smartFeedbackBucket {
	prefix := smartexternal.Default.Identity().ConfigurationID + "/"
	out := map[string]smartFeedbackBucket{}
	for key, b := range f.cache().FilterByKeyPrefix(prefix) {
		label := key[len(prefix):]
		_, purpose, _ := strings.Cut(label, "/")
		b.Calibration = b.factors(purpose, time.Now())
		out[label] = b
	}
	return out
}
