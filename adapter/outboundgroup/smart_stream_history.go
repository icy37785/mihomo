package outboundgroup

import (
	"encoding/json"
	"strings"
	"time"

	"github.com/metacubex/mihomo/component/smart"
	C "github.com/metacubex/mihomo/constant"
	"github.com/metacubex/mihomo/log"
)

func mediaFingerprint(id string) bool {
	if len(id) != 32 {
		return false
	}
	for _, c := range id {
		if !(c >= '0' && c <= '9' || c >= 'a' && c <= 'f') {
			return false
		}
	}
	return true
}

const (
	streamHintAge       = 3 * time.Hour
	streamSlowHintAge   = 30 * time.Hour
	mediaHistoryVersion = 3 // Only segmented transfers teach unknown media roles.
)

func mediaHintAge(sample smart.MediaSample) time.Duration {
	if sample.Slow {
		return streamSlowHintAge
	}
	return streamHintAge
}

func (k streamKey) historyTag() string {
	return k.scope + "/" + k.network.String()
}

// Persist only route fingerprints, never display names or live flow state.
// Merge through the same per-node lock and write queue as other node data.
func (s *Smart) saveMedia(k streamKey, start time.Time, sample smart.MediaSample) {
	if !mediaFingerprint(k.id) || k.scope == "" || s.store == nil || s.ctx == nil || s.ctx.Err() != nil {
		return
	}
	tag := k.historyTag()
	s.store.UpdateNodeState(s.Name(), s.configName, k.id, func(n *smart.NodeState) {
		// Do not merge unversioned history into the new behavioral classifier.
		// The first new sample also performs the one-time migration cleanup.
		if n.MediaVersion != mediaHistoryVersion {
			n.Media = nil
			n.MediaVersion = mediaHistoryVersion
		}
		if n.Media == nil {
			n.Media = make(map[string]smart.MediaSample)
		}
		old := n.Media[tag]
		// A recovering stream can revoke only its own persisted penalty.
		if sample.At == 0 {
			if old.At == start.UnixMilli() && old.Rate == 0 {
				delete(n.Media, tag)
			}
			return
		}
		if old.At > sample.At || old.At > start.UnixMilli() && (old.Rate == 0 || sample.Rate == 0) {
			return
		}
		if _, exists := n.Media[tag]; !exists && len(n.Media) >= 64 {
			var oldest string
			for key, value := range n.Media {
				if oldest == "" || value.At < n.Media[oldest].At {
					oldest = key
				}
			}
			delete(n.Media, oldest)
		}
		n.Media[tag] = sample
	})
}

func (s *Smart) restoreMedia(now time.Time) {
	if s.store == nil || s.GroupBase == nil || s.configName == "" {
		return
	}
	states, err := s.store.GetNodeStates(s.Name(), s.configName)
	if err != nil {
		log.Warnln("[Smart] Cannot restore media history: %v", err)
		return
	}
	for id, data := range states {
		if !mediaFingerprint(id) {
			continue
		}
		var n smart.NodeState
		if err := json.Unmarshal(data, &n); err != nil {
			log.Warnln("[Smart] Invalid node history: %v", err)
			continue
		}
		if n.Name != id {
			continue
		}
		if n.MediaVersion != mediaHistoryVersion {
			continue
		}
		for tag, v := range n.Media {
			scope, network, ok := mediaHistoryTag(tag)
			if !ok || v.At > now.UnixMilli() || now.Sub(time.UnixMilli(v.At)) >= mediaHintAge(v) {
				continue
			}
			learnedMediaHosts.Set(scope, struct{}{})
			s.streamCache.Set(streamKey{scope, id, network}, streamStatus{hint: v})
		}
	}
}

func mediaHistoryTag(tag string) (string, C.NetWork, bool) {
	parts := strings.Split(tag, "/")
	if len(parts) == 3 && parts[0] == "cdn" {
		parts = parts[1:]
	}
	if len(parts) != 2 || parts[0] == "" || len(parts[0]) > 253 {
		return "", C.TCP, false
	}
	var network C.NetWork
	switch parts[1] {
	case "tcp":
		network = C.TCP
	case "udp":
		network = C.UDP
	default:
		return "", C.TCP, false
	}
	return parts[0], network, parts[0] != ""
}
