package outboundgroup

import (
	"context"
	"encoding/json"
	"errors"
	"net"
	"slices"
	"sync"
	"time"

	"github.com/metacubex/mihomo/common/lru"
	"github.com/metacubex/mihomo/component/smart"
	"github.com/metacubex/mihomo/component/smartexternal"
	C "github.com/metacubex/mihomo/constant"
	"github.com/metacubex/mihomo/log"
	"github.com/metacubex/mihomo/tunnel"
	"github.com/metacubex/mihomo/tunnel/statistic"
)

const (
	smartDownloadWindow   = 3 * time.Second
	smartDownloadReport   = 30 * time.Second
	smartDownloadCooldown = 5 * time.Minute
)

type smartDownloadQuality struct {
	start            time.Time
	upload, download int64
	reference        float64
	slowWindows      int
}

func (q *smartDownloadQuality) observe(before, now time.Time, up, down int64) (reason string, rate, reference float64) {
	if !now.After(before) {
		return
	}
	if down <= 0 || now.Sub(before) > 2*smartDownloadWindow {
		*q = smartDownloadQuality{}
		return
	}
	if q.start.IsZero() {
		q.start = before
	}
	q.upload += up
	q.download += down
	duration := now.Sub(q.start)
	if duration < smartDownloadWindow {
		return
	}
	up, down = q.upload, q.download
	q.start, q.upload, q.download = now, 0, 0
	if down <= up {
		*q = smartDownloadQuality{}
		return
	}
	rate = float64(down) / duration.Seconds()
	reference = q.reference
	if reference > 0 && rate < .75*reference {
		q.slowWindows++
		if q.slowWindows == 2 {
			reason = "sustained-rate-drop"
		}
		return
	}
	q.slowWindows = 0
	if rate < 16*1024 {
		return "sustained-low-throughput", rate, reference
	}
	if rate > q.reference {
		q.reference = rate
	}
	return
}

type smartDownloadObserver struct {
	stream                                     streamSample
	group                                      *Smart
	proxy                                      C.Proxy
	winner                                     []string
	mu                                         sync.Mutex
	closed                                     bool
	last, reportAt, lastDown                   time.Time
	upload, download, reportedUp, reportedDown int64
	delivery                                   *smartDelivery
	quality                                    smartDownloadQuality
	low                                        bool
}

type smartDownloadConn struct {
	C.Conn
	observer *smartDownloadObserver
}

func (c *smartDownloadConn) Upstream() any           { return c.Conn }
func (c *smartDownloadConn) ReaderReplaceable() bool { return true }
func (c *smartDownloadConn) WriterReplaceable() bool { return true }
func (c *smartDownloadConn) ObserveTraffic(tracker statistic.Tracker, now time.Time, closed bool) {
	c.observer.observe(tracker, now, closed)
}

type smartDownloadPacketConn struct {
	C.PacketConn
	observer *smartDownloadObserver
}

func (c *smartDownloadPacketConn) Upstream() any           { return c.PacketConn }
func (c *smartDownloadPacketConn) ReaderReplaceable() bool { return true }
func (c *smartDownloadPacketConn) WriterReplaceable() bool { return c.observer.delivery == nil }
func (c *smartDownloadPacketConn) WriteTo(data []byte, addr net.Addr) (int, error) {
	d := c.observer.delivery
	d.destination(addr)
	n, err := c.PacketConn.WriteTo(data, addr)
	if err == nil && n > 0 && d != nil && d.written.Load().IsZero() {
		d.written.CompareAndSwap(time.Time{}, time.Now())
	}
	return n, err
}
func (c *smartDownloadPacketConn) ObserveTraffic(tracker statistic.Tracker, now time.Time, closed bool) {
	c.observer.observe(tracker, now, closed)
}

type smartDownloadEvent struct {
	SchemaVersion int       `json:"schema_version"`
	At            time.Time `json:"at"`
	Event         string    `json:"event"`
	FlowID        string    `json:"flow_id"`
	Group         string    `json:"group"`
	Node          string    `json:"node"`
	Destination   string    `json:"destination"`
	SourceIP      string    `json:"source_ip,omitempty"`
	AddressFamily string    `json:"address_family"`
	Network       string    `json:"network"`
	MediaDomain   string    `json:"media_domain,omitempty"`
	Uploaded      int64     `json:"uploaded_bytes"`
	Downloaded    int64     `json:"downloaded_bytes"`
	Duration      string    `json:"duration"`
	Rate          float64   `json:"download_bytes_per_second,omitempty"`
	Reference     float64   `json:"reference_bytes_per_second,omitempty"`
}

// SmartThroughput uses tracker IDs. Link a live window to its decision
// without waiting for the terminal receipt or copying client addresses.
func (e smartDownloadEvent) mediaWindow(d *smartDelivery, idle time.Duration) map[string]any {
	return map[string]any{
		"event": "smart_media_window", "flow_id": d.FlowID, "tracker_id": e.FlowID,
		"endpoint_id": d.EndpointID, "node": e.Node, "group": e.Group, "network": e.Network,
		"media_domain": e.MediaDomain, "duration": e.Duration, "downloaded_bytes": e.Downloaded,
		"download_bytes_per_second": e.Rate, "download_idle_ms": idle.Milliseconds(),
	}
}

func (o *smartDownloadObserver) observeFirstReply(info *statistic.TrackerInfo, now time.Time, down int64) {
	d, s := o.delivery, o.group
	if d == nil || d.stream != "" || d.Network != "tcp" || d.business == "" || d.EndpointID == "" || !lateSmallReply(d.first.Load()-1, down) {
		return
	}
	if s.ctx.Err() != nil || s.selected.Load() != "" || d.ConfigurationID != smartexternal.Default.Identity().ConfigurationID ||
		!slices.Equal(info.Chain, d.chain) || info.DownloadDegraded() {
		return
	}
	d.lateObserved = true
	if action := s.businessHealth().observeLate(d, now); action != "" {
		d.HealthAction = action
		if action == "late_avoid" {
			d.invalidateWinner(s)
		}
	}
}

func (o *smartDownloadObserver) observe(tracker statistic.Tracker, now time.Time, closed bool) {
	info := tracker.Info()
	o.mu.Lock()
	if o.closed || (!o.last.IsZero() && !now.After(o.last) && !closed) {
		o.mu.Unlock()
		return
	}
	if o.last.IsZero() {
		o.last, o.reportAt = info.Start, info.Start
	}
	if now.Before(o.last) {
		now = o.last
	}
	o.closed = closed
	up, down := info.UploadTotal.Load(), info.DownloadTotal.Load()
	reason, rate, reference := o.quality.observe(o.last, now, up-o.upload, down-o.download)
	if !closed {
		o.observeStream(info, now, up, down, rate)
		if o.download == 0 && down > 0 {
			o.observeFirstReply(info, now, down)
		}
	}
	if o.delivery != nil {
		o.delivery.sample(rate, o.quality.start.IsZero())
		// Sampled by the tracker once per second, including a final close
		// sample. Do not instrument the socket read hot path.
		if down > o.download {
			o.lastDown = now
		}
		if closed && !o.lastDown.IsZero() {
			idle := now.Sub(o.lastDown).Milliseconds()
			o.delivery.DownloadIdleMS = &idle
		}
	}
	if reason == "sustained-low-throughput" && o.low {
		reason = ""
	}
	if reason == "sustained-low-throughput" {
		o.low = true
	} else if o.quality.start.IsZero() || rate >= 16*1024 {
		o.low = false
	}
	host, source, family := smartexternal.TrafficScope(info.Metadata)
	mediaDomain := ""
	if o.delivery != nil && !o.delivery.mixed.Load() {
		mediaDomain = o.delivery.stream
	}
	event := smartDownloadEvent{SchemaVersion: 1, At: now, FlowID: tracker.ID(), Group: o.group.Name(), Node: o.proxy.Name(),
		Destination: host, SourceIP: source, AddressFamily: family, Network: info.Metadata.NetWork.String(),
		MediaDomain: mediaDomain,
		Uploaded:    up, Downloaded: down, Duration: now.Sub(info.Start).String()}
	var window *smartDownloadEvent
	var mediaWindow map[string]any
	if now.Sub(o.reportAt) >= smartDownloadReport {
		linked := mediaDomain != "" && o.delivery.FlowID != "" && statistic.SmartTrafficObservationEnabled()
		if up != o.reportedUp || down != o.reportedDown || linked {
			sample := event
			sample.Uploaded, sample.Downloaded = up-o.reportedUp, down-o.reportedDown
			sample.Event, sample.Duration = "transfer_window", now.Sub(o.reportAt).String()
			sample.Rate = float64(sample.Downloaded) / now.Sub(o.reportAt).Seconds()
			if linked {
				last := o.lastDown
				if last.IsZero() {
					last = info.Start
				}
				mediaWindow = sample.mediaWindow(o.delivery, now.Sub(last))
			}
			if sample.Uploaded != 0 || sample.Downloaded != 0 {
				window = &sample
			}
		}
		o.reportAt, o.reportedUp, o.reportedDown = now, up, down
	}
	o.last, o.upload, o.download = now, up, down
	o.mu.Unlock()

	if mediaWindow != nil {
		logSmartDecision(mediaWindow)
	}
	if closed && o.delivery != nil {
		o.delivery.finish(o.group, tracker)
	}
	if statistic.SmartTrafficObservationEnabled() {
		if window != nil {
			logSmartDownloadEvent(*window)
		}
		if closed {
			event.Event = "transfer_closed"
			logSmartDownloadEvent(event)
		} else if reason != "" {
			event.Event, event.Rate, event.Reference = reason, rate, reference
			logSmartDownloadEvent(event)
		}
	}
	if !closed && reason == "sustained-rate-drop" && (statistic.SmartTrafficObservationEnabled() || o.group.downloadCooldown != nil) {
		o.group.handleDownloadDegradation(tracker, o.proxy, o.winner, host, source, family, now)
	}
}

func logSmartDownloadEvent(event smartDownloadEvent) {
	data, err := json.Marshal(event)
	if err != nil {
		log.Warnln("[SmartThroughput] encode observation: %v", err)
		return
	}
	log.Debugln("[SmartThroughput] %s", data)
}

type smartDownloadKey struct {
	host, family string
	port         uint16
	proxy        string
}

func (s *Smart) downloadCooling(m *C.Metadata, node string) bool {
	if s.downloadCooldown == nil || m.NetWork != C.TCP || m.Type == C.INNER {
		return false
	}
	host, _, family := smartexternal.TrafficScope(m)
	_, cooling := s.downloadCooldown.Get(smartDownloadKey{host, family, m.DstPort, node})
	return cooling
}

func (s *Smart) downloadCandidates(metadata *C.Metadata, members []C.Proxy) []C.Proxy {
	if s.downloadCooldown == nil || metadata.NetWork != C.TCP || metadata.Type == C.INNER {
		return members
	}
	host, _, family := smartexternal.TrafficScope(metadata)
	if streamScope(metadata) == "" {
		return members
	}
	idFor := s.memberIDs(members)
	var filtered []C.Proxy
	for i, p := range members {
		if _, cooling := s.downloadCooldown.Get(smartDownloadKey{host, family, metadata.DstPort, idFor(p)}); cooling {
			if filtered == nil {
				filtered = append(make([]C.Proxy, 0, len(members)), members[:i]...)
			}
			continue
		}
		if filtered != nil {
			filtered = append(filtered, p)
		}
	}
	if filtered == nil || len(s.eligibleMembers(metadata, filtered, false)) == 0 {
		return members
	}
	return filtered
}

func newSmartDownloadCooldown() *lru.LruCache[smartDownloadKey, struct{}] {
	return lru.New(lru.WithAge[smartDownloadKey, struct{}](int64(smartDownloadCooldown/time.Second)),
		lru.WithSize[smartDownloadKey, struct{}](smart.MinTargetsLimit))
}

func (s *Smart) handleDownloadDegradation(tracker statistic.Tracker, proxy C.Proxy, winner []string, host, source, family string, now time.Time) {
	info := tracker.Info()
	m := info.Metadata
	if m.NetWork != C.TCP || streamScope(m) == "" || s.selected.Load() != "" || s.ctx.Err() != nil {
		return
	}
	identity := smartexternal.Default.Identity()
	if m.ObservationConfigurationID == "" || m.ObservationConfigurationID != identity.ConfigurationID {
		return
	}
	smartexternal.Default.Revoke(identity, smartexternal.Revocation{SourceIP: source, Destination: host,
		AddressFamily: family, Network: "tcp", Group: s.Name(), Node: proxy.Name(), Chains: info.Chain,
		At: now, Until: now.Add(smartDownloadCooldown), FlowID: tracker.ID(), Reason: "confirmed_download_degradation"})
	if s.downloadCooldown == nil {
		return
	}

	s.winnerMu.Lock()
	if s.selected.Load() != "" {
		s.winnerMu.Unlock()
		return
	}
	members := s.GetProxies(false)
	if member := s.indexMembers(members); member != nil && member.byName[proxy.Name()] == nil {
		s.winnerMu.Unlock()
		return
	}
	available := s.eligibleMembers(m, members, false)
	key := smartDownloadKey{host, family, m.DstPort, routeID(proxy)}
	hasAlternative := false
	for _, alternative := range available {
		id := routeID(alternative)
		_, cooling := s.downloadCooldown.Get(smartDownloadKey{host, family, m.DstPort, id})
		if id != routeID(proxy) && !cooling && !s.exitWatch.Suspected(m.WildcardTarget, id) {
			hasAlternative = true
			break
		}
	}
	if hasAlternative {
		s.downloadCooldown.Set(key, struct{}{})
		s.store.InvalidateUnwrapResult(s.Name(), s.configName, s.unwrapKey(m), winner)
	}
	s.winnerMu.Unlock()
	if hasAlternative {
		info.MarkDownloadDegraded()
		if err := tracker.Close(); err != nil {
			log.Debugln("[Smart] Close degraded download %s: %v", tracker.ID(), err)
		}
	}
}

// Called synchronously before the tunnel closes an untracked connection.
// Do not manufacture a tracker or count the failure again on Close.
func (c *smartDownloadConn) HandshakeFailed(m *C.Metadata, err error) {
	o := c.observer
	o.mu.Lock()
	if o.closed || o.delivery == nil {
		o.mu.Unlock()
		return
	}
	o.closed = true
	d, s := o.delivery, o.group
	o.mu.Unlock()
	switch {
	case s.ctx.Err() != nil || d.ConfigurationID != smartexternal.Default.Identity().ConfigurationID || s.selected.Load() != "":
		d.Outcome = "stale"
	// During the mandatory first write, an idle transport timeout
	// means the tunnel never obtained a usable stream.
	case errors.Is(err, context.Canceled) || errors.Is(err, net.ErrClosed) && !transportTimeout(err):
		d.Outcome = "canceled"
	case tunnel.ShouldStopRetry(err):
		d.Outcome = "request_error"
	default:
		d.Outcome = "handshake_error"
		d.ErrorClass = deliveryErrorClass(err)
	}
	d.report(s, m)
}
