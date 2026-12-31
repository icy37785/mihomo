package outboundgroup

import (
	"context"
	"encoding/json"
	"errors"
	"hash/maphash"
	"io"
	"net"
	"net/netip"
	"strconv"
	"strings"
	"sync"
	"syscall"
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
	if streamScope(m) != "" {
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
	TargetTag          string `json:"target_tag,omitempty"`
	DownloadIdleMS     *int64 `json:"download_idle_ms,omitempty"`
	UnansweredMS       *int64 `json:"unanswered_ms,omitempty"`
	FeedbackDelayMS    int64  `json:"feedback_delay_ms,omitempty"`
	FirstRelayEnd      string `json:"first_relay_end,omitempty"`
	Uploaded           int64  `json:"uploaded_bytes,omitempty"`
	Downloaded         int64  `json:"downloaded_bytes,omitempty"`
	LifetimeMS         int64  `json:"lifetime_ms,omitempty"`
	MediaDomain        string `json:"media_domain,omitempty"`
	lateObserved       bool
	pending            *pendingDelivery
	confirmUDP         func(time.Time)
	udpDialMS          int64
	stream             string
	mediaHost          string
	business, cacheKey string
	winner             []string
	RequestID          string `json:"request_id,omitempty"`
	Attempt            int    `json:"attempt,omitempty"`
	HealthAction       string `json:"health_action,omitempty"`
	TargetEvidence     string `json:"target_evidence,omitempty"`
	CacheInvalidated   bool   `json:"cache_invalidated,omitempty"`
	ErrorClass         string `json:"error_class,omitempty"`

	EndpointID    string `json:"endpoint_id,omitempty"`
	service       string
	hop           string
	started       time.Time
	SampleLimited bool `json:"sample_limited,omitempty"`

	FlowID            string  `json:"flow_id"`
	TrackerID         string  `json:"tracker_id,omitempty"`
	ConfigurationID   string  `json:"configuration_id"`
	Network           string  `json:"network"`
	Purpose           string  `json:"request_purpose"`
	Node              string  `json:"node"`
	Route             string  `json:"route"`
	Outcome           string  `json:"outcome"`
	FirstResponseMS   *int64  `json:"first_response_ms,omitempty"`
	ShortRate         float64 `json:"short_transfer_bytes_per_second,omitempty"`
	SustainedRate     float64 `json:"sustained_bytes_per_second,omitempty"`
	TCPDialMS         int64   `json:"tcp_dial_ms,omitempty"`
	SelectionMS       int64   `json:"selection_elapsed_ms"`
	chain             C.Chain
	written           atomic.TypedValue[time.Time]
	first             atomic.Int64
	peer              atomic.Pointer[netip.AddrPort]
	mixed             atomic.Bool
	readErr, writeErr *atomic.TypedValue[error]
	lastRate          float64
	rateSum           float64
	windows           int
}

func newSmartDelivery(d smartexternal.Decision, node string) *smartDelivery {
	return &smartDelivery{RequestID: d.RequestID, Attempt: d.Attempt, FlowID: d.FlowID, ConfigurationID: d.ConfigurationID, Network: d.Network, Purpose: d.RequestPurpose, Node: node, Route: d.WinnerRecheck, SelectionMS: *d.SelectionComparison.SelectionElapsedMillis, chain: d.Chains}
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

// A local close or deadline cannot establish a remote transport failure.
func deliveryCanceled(err error) bool {
	return errors.Is(err, context.Canceled) || errors.Is(err, net.ErrClosed) || errors.Is(err, io.ErrClosedPipe) || isSmartDeadline(err)
}

func smartTransferError(read, write error) error {
	if read != nil && !errors.Is(read, io.EOF) {
		// A teardown on the read side must not mask a concrete write failure.
		if deliveryCanceled(read) && write != nil && !errors.Is(write, io.EOF) && !deliveryCanceled(write) {
			return write
		}
		return read
	}
	if !errors.Is(write, io.EOF) {
		return write
	}
	return nil
}

// Measure silence after the first successful write, not from dial start.
// With no corresponding write timestamp we cannot blame an idle connection.
func (d *smartDelivery) silentOutcome(upload int64, now time.Time) string {
	if d.Network != "tcp" {
		return "unobserved"
	}
	if upload == 0 {
		return "idle"
	}
	written := d.written.Load()
	if !written.IsZero() && now.Sub(written) >= 2*time.Second {
		return "no_response"
	}
	return "upload_only"
}

func (d *smartDelivery) finish(s *Smart, t statistic.Tracker) {
	info := t.Info()
	d.TrackerID = t.ID()
	d.FirstRelayEnd = info.FirstRelayEnd()
	d.Uploaded = info.UploadTotal.Load()
	d.Downloaded = info.DownloadTotal.Load()
	if !info.Start.IsZero() {
		d.LifetimeMS = time.Since(info.Start).Milliseconds()
	}
	err := smartTransferError(d.readErr.Load(), d.writeErr.Load())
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
	case info.Metadata.SmartBlock == "degraded" || info.Metadata.SmartBlock == "blocked" || deliveryCanceled(err):
		d.Outcome = "canceled"
		if err != nil {
			d.ErrorClass = deliveryErrorClass(err)
		}
	case err != nil && !errors.Is(err, io.EOF) && info.DownloadTotal.Load() == 0:
		d.Outcome = "transport_error"
	case first == 0 && info.DownloadTotal.Load() > 0 && err != nil && !errors.Is(err, io.EOF):
		d.Outcome = "response_then_error"
	case info.DownloadTotal.Load() == 0 && d.Network == "tcp":
		d.Outcome = d.silentOutcome(info.UploadTotal.Load(), time.Now())
	case first == 0 || info.DownloadTotal.Load() == 0:
		d.Outcome = "unobserved"
	default:
		d.Outcome = "response"
		if err != nil && !errors.Is(err, io.EOF) {
			d.Outcome = "response_then_error"
		}
		ms := first - 1
		d.FirstResponseMS = &ms
		if d.windows > 0 {
			d.SustainedRate = d.rateSum / float64(d.windows)
		}
	}
	if d.Outcome == "transport_error" || d.Outcome == "response_then_error" {
		d.ErrorClass = deliveryErrorClass(err)
		// A generic adapter close carries no framing or completion proof.
		// Preserve bytes, first read and relay direction without training.
		if d.Network == "tcp" && d.Outcome == "response_then_error" && d.ErrorClass == "closed" {
			d.Outcome = "response_then_close"
		}
	}
	d.report(s, info.Metadata)
}

// A reset after substantial delivery is ambiguous. Keep its original
// outcome and evaluate repeated resets only in the download window.
func (d *smartDelivery) establishedTransfer() bool {
	return d.Outcome == "response_then_error" && (d.Downloaded >= 256*1024 || d.LifetimeMS >= 30000 && d.Downloaded >= 16*1024)
}

func (d *smartDelivery) report(s *Smart, m *C.Metadata) {
	d.pending.release()
	now := time.Now()
	d.observeSegment(now)
	if !d.started.IsZero() && (d.Outcome == "transport_error" || d.Outcome == "handshake_error" || d.Outcome == "no_response") {
		d.FeedbackDelayMS = now.Sub(d.started).Milliseconds()
	}
	d.applyFeedback(s, m, now)
	if statistic.SmartTrafficObservationEnabled() {
		d.observeTermination(m, now)
		logSmartDecision(d)
	}
}

func (d *smartDelivery) invalidateWinner(s *Smart) {
	if !d.CacheInvalidated && len(d.winner) > 0 && s.selected.Load() == "" && s.ctx.Err() == nil {
		d.CacheInvalidated = s.store.InvalidateUnwrapResult(s.Name(), s.configName, d.cacheKey, d.winner)
	}
}

func (d *smartDelivery) applyFeedback(s *Smart, m *C.Metadata, now time.Time) {
	tcp := d.Network == "tcp" && d.business != "" && d.EndpointID != ""
	if tcp && !d.mixed.Load() && (d.Outcome == "response" || d.Outcome == "no_response") {
		if action := s.businessHealth().targetSilence(d, m, now); action != "" {
			d.HealthAction = action
			d.SampleLimited = true
			return
		}
	}
	if !d.mixed.Load() && (tcp && d.Outcome == "response_then_error" && !d.establishedTransfer() ||
		d.Network == "udp" && d.stream == "" && d.Outcome == "unobserved") {
		d.TargetTag = deliveryTarget(m)
	}
	invalidate := s.streamResult(d, now)
	if tcp {
		action := s.businessHealth().deliveryResult(d, now)
		if action != "" {
			d.HealthAction = action
		}
		invalidate = invalidate || d.Outcome == "transport_error" || d.Outcome == "handshake_error" ||
			action == "late_avoid" || action == "silent_burst_avoid" || action == "silent_avoid" || action == "interrupted_avoid" || downloadAvoided(action)
	}
	if invalidate {
		d.invalidateWinner(s)
	}
	if s.adaptive != nil && d.evaluable() && !d.establishedTransfer() {
		if d.Network == "tcp" && d.EndpointID != "" && (d.Outcome == "response" || d.Outcome == "transport_error" || d.Outcome == "no_response" || d.Outcome == "handshake_error") {
			s.businessHealth().confirm(nil, d.EndpointID, d.started, d.Outcome == "response", now)
		}
		stream := "delivery"
		if d.Outcome != "response" {
			stream = "delivery_failure"
		}
		d.SampleLimited = !s.adaptive.admitRoute(m, stream, d.EndpointID, now)
		if !d.SampleLimited {
			s.adaptive.record(d)
			if d.Network != "tcp" || d.Outcome == "no_response" || d.Outcome == "degraded" {
				s.adaptive.noteIncident(d, now)
			}
		}
	}
	if !d.SampleLimited {
		s.feedback.record(d)
	}
}

// Use the same process-local destination identity for diagnostics and attribution.
var targetSeed = maphash.MakeSeed()

func (d *smartDelivery) observeTermination(m *C.Metadata, now time.Time) {
	switch d.Outcome {
	case "no_response", "transport_error", "response_then_error", "response_then_close", "canceled", "unobserved", "handshake_error":
	default:
		return
	}
	if d.mixed.Load() {
		return
	}
	if written := d.written.Load(); !written.IsZero() && d.Downloaded == 0 && d.first.Load() == 0 && !now.Before(written) {
		ms := now.Sub(written).Milliseconds()
		d.UnansweredMS = &ms
	}
	if d.TargetTag == "" {
		d.TargetTag = deliveryTarget(m)
	}
}

func deliveryTarget(m *C.Metadata) string {
	if m == nil {
		return ""
	}
	host, _, _ := smartexternal.TrafficScope(m)
	if host == "" {
		return ""
	}
	return strconv.FormatUint(maphash.String(targetSeed, net.JoinHostPort(host, strconv.Itoa(int(m.DstPort)))), 16)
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
	Silent      uint64  `json:"no_response,omitempty"`
	Interrupted uint64  `json:"interrupted,omitempty"`
	Responses   uint64  `json:"responses"`
	Errors      uint64  `json:"errors"`
	Transfers   uint64  `json:"transfers"`
	LatencyMS   float64 `json:"response_ms"`
	Rate        float64 `json:"sustained_bytes_per_second"`
	last        time.Time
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

func (d *smartDelivery) evaluable() bool {
	return d.Outcome == "handshake_error" || d.Outcome == "no_response" || d.Outcome == "response" || d.Outcome == "response_then_error" && d.FirstResponseMS != nil || d.Outcome == "degraded" || d.Outcome == "transport_error"
}
func (f *smartFeedback) record(d *smartDelivery) {
	if !d.evaluable() {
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
		r.observe(d)
		return b, false
	})
}

// Interrupted transfers have delivered bytes, but cannot establish reliable
// latency or throughput. Bound their penalty below a no-response failure.
func (r smartResults) count() uint64 { return r.Responses + r.Errors + r.Interrupted + r.Silent }

func (r smartResults) failureCost() float64 {
	total := r.count()
	if total == 0 {
		return 0
	}
	return (float64(r.Errors) + 0.25*float64(r.Interrupted) + 0.5*float64(r.Silent)) / float64(total)
}

func (r *smartResults) observe(d *smartDelivery) {
	r.last = time.Now()
	if d.Outcome == "no_response" {
		r.Silent++
		return
	}
	if d.Outcome == "response_then_error" {
		r.Interrupted++
		return
	}
	if d.FirstResponseMS == nil {
		r.Errors++
		return
	}
	r.Responses++
	r.LatencyMS = feedbackAverage(r.LatencyMS, float64(*d.FirstResponseMS+d.SelectionMS), r.Responses)
	if d.SustainedRate > 0 {
		r.Transfers++
		r.Rate = feedbackAverage(r.Rate, d.SustainedRate, r.Transfers)
	}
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
		if r.failureCost() > base.failureCost()+.1 {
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

// Some transports wrap net.ErrClosed even for a real idle timeout.
func transportTimeout(err error) bool {
	var timeout interface{ Timeout() bool }
	return errors.As(err, &timeout) && timeout.Timeout()
}

func deliveryErrorClass(err error) string {
	switch {
	case isSmartDeadline(err) || transportTimeout(err):
		return "timeout"
	case errors.Is(err, io.ErrUnexpectedEOF):
		return "unexpected_eof"
	case errors.Is(err, io.EOF):
		return "eof"
	case errors.Is(err, syscall.ECONNRESET):
		return "reset"
	case errors.Is(err, syscall.ECONNREFUSED):
		return "refused"
	case errors.Is(err, io.ErrClosedPipe):
		return "closed_pipe"
	case errors.Is(err, net.ErrClosed):
		return "closed"
	case errors.Is(err, syscall.ENETUNREACH):
		return "network_unreachable"
	case errors.Is(err, syscall.EHOSTUNREACH):
		return "host_unreachable"
	case errors.Is(err, syscall.ETIMEDOUT):
		return "timeout"
	case errors.Is(err, syscall.ECONNABORTED):
		return "aborted"
	case errors.Is(err, syscall.EPIPE):
		return "broken_pipe"
	default:
		var op *net.OpError
		if errors.As(err, &op) {
			switch op.Op {
			case "read":
				return "read_error"
			case "write":
				return "write_error"
			case "dial":
				return "dial_error"
			}
		}
		// Use fixed labels only. Error messages can contain addresses or credentials.
		msg := strings.ToLower(err.Error())
		for _, kind := range []string{"timeout", "reset", "broken pipe", "refused", "tls", "quic", "eof", "stream canceled", "authentication", "unreachable", "closed"} {
			if strings.Contains(msg, kind) {
				return strings.ReplaceAll(kind, " ", "_")
			}
		}
		return "other"
	}
}

func normalDelivery(m *C.Metadata) bool { return m.SmartBlock == "" || m.SmartBlock == "normal" }
