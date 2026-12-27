package outboundgroup

import (
	"encoding/json"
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
	streamHintAge     = 3 * time.Hour
	streamSlowHintAge = 30 * time.Hour
)

func mediaHintAge(sample smart.MediaSample) time.Duration {
	if sample.Slow {
		return streamSlowHintAge
	}
	return streamHintAge
}

// Legacy YouTube samples mixed page transfers with video payloads.
func (k streamKey) historyTag() string {
	tag := k.scope + "/" + k.network.String()
	if k.scope == "googlevideo.com" {
		return "cdn/" + tag
	}
	return tag
}

// Persist only route fingerprints, never display names or live flow state.
// Merge through the same per-node lock and write queue as other node data.
func (s *Smart) saveMedia(k streamKey, start time.Time, sample smart.MediaSample) {
	if !mediaFingerprint(k.id) || s.store == nil || s.ctx == nil || s.ctx.Err() != nil || smartMediaDomain(k.scope) != k.scope {
		return
	}
	tag := k.historyTag()
	s.store.UpdateNodeState(s.Name(), s.configName, k.id, func(n *smart.NodeState) {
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
		for _, scope := range []string{"googlevideo.com", "hls.ttvnw.net"} {
			for _, network := range []C.NetWork{C.TCP, C.UDP} {
				key := streamKey{scope, id, network}
				v, ok := n.Media[key.historyTag()]
				if !ok || v.At > now.UnixMilli() || now.Sub(time.UnixMilli(v.At)) >= mediaHintAge(v) {
					continue
				}
				s.streamCache.Set(key, streamStatus{hint: v})
			}
		}
	}
}
