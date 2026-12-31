package outboundgroup

import (
	"net/netip"
	"strings"
	"time"

	"github.com/metacubex/mihomo/common/lru"
	C "github.com/metacubex/mihomo/constant"
)

// Only the traffic role is shared. Route quality stays local to a Smart group.
var learnedMediaHosts = lru.New(lru.WithSize[string, struct{}](2048), lru.WithAge[string, struct{}](int64(streamHintAge/time.Second)))
var mediaSegments = lru.New(lru.WithSize[string, time.Time](2048), lru.WithAge[string, time.Time](90))

func mediaHost(m *C.Metadata) string {
	if m == nil || m.Type == C.INNER || m.DstPort == 0 {
		return ""
	}
	host := m.ObservationHost
	if host == "" {
		host = m.RuleHost()
	}
	host = strings.ToLower(strings.TrimSuffix(host, "."))
	if len(host) > 253 || !strings.Contains(host, ".") || strings.ContainsAny(host, "/ :") {
		return ""
	}
	if _, err := netip.ParseAddr(host); err == nil {
		return ""
	}
	return host
}

func streamScope(m *C.Metadata) string {
	k := mediaHost(m)
	if scope := smartMediaDomain(k); scope != "" {
		return scope
	}
	if _, ok := learnedMediaHosts.Get(k); ok {
		return k
	}
	return ""
}

func (d *smartDelivery) initMedia(m *C.Metadata) {
	d.mediaHost = mediaHost(m)
	if smartMediaDomain(d.mediaHost) != "" {
		d.markMedia()
	} else if _, ok := learnedMediaHosts.Get(d.mediaHost); ok {
		d.markMedia()
	}
}

func (d *smartDelivery) markMedia() {
	d.stream = smartMediaDomain(d.mediaHost)
	if d.stream == "" {
		d.stream = d.mediaHost
	}
	d.MediaDomain, d.Purpose = d.stream, "media"
}

// These two protocol-specific aliases predate behavioral learning and remain
// useful for the first request. New hosts are learned from transfer behavior.
func smartMediaDomain(host string) string {
	switch {
	case host == "googlevideo.com" || strings.HasSuffix(host, ".googlevideo.com"):
		return "googlevideo.com"
	case host == "hls.ttvnw.net" || strings.HasSuffix(host, ".hls.ttvnw.net"):
		return "hls.ttvnw.net"
	default:
		return ""
	}
}

// A single sustained transfer proves capacity, not playback. Only separate
// completed segments teach a new host role. Keep bulk and API traffic on
// ordinary delivery feedback even when their byte counters look like video.
func (d *smartDelivery) observeSegment(now time.Time) {
	if d.stream != "" || d.mediaHost == "" || d.mixed.Load() || d.started.IsZero() || d.Outcome != "response" ||
		d.Purpose == "download" || d.Purpose == "communication" || d.Purpose == "latency" ||
		d.Uploaded <= 0 || d.Downloaded < 256<<10 || d.Downloaded > 4<<20 || d.Uploaded > d.Downloaded/8 ||
		now.Sub(d.started) < time.Second || now.Sub(d.started) > 15*time.Second {
		return
	}
	repeated := false
	mediaSegments.Compute(d.mediaHost, func(last time.Time, ok bool) (time.Time, bool) {
		if ok && !d.started.After(last) {
			return last, false
		}
		repeated = ok && now.Sub(last) < 90*time.Second
		return now, false
	})
	if repeated {
		learnedMediaHosts.Set(d.mediaHost, struct{}{})
		d.markMedia()
	}
}
