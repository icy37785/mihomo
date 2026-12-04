package outboundgroup

import (
	"net/netip"
	"sync"

	"github.com/metacubex/mihomo/common/lru"
	"github.com/metacubex/mihomo/component/smart"
	C "github.com/metacubex/mihomo/constant"
)

type smartFloodKey struct {
	target  string
	address string
	ip      netip.Addr
}

func (s *Smart) floodKey(metadata *C.Metadata) smartFloodKey {
	return smartFloodKey{s.unwrapKey(metadata), metadata.RemoteAddress(), metadata.DstIP}
}

type smartFloodAttempts struct {
	mu    sync.Mutex
	nodes map[string]struct{}
}

type smartFloodRetries struct {
	once    sync.Once
	targets *lru.LruCache[smartFloodKey, *smartFloodAttempts]
}

func (r *smartFloodRetries) cache() *lru.LruCache[smartFloodKey, *smartFloodAttempts] {
	r.once.Do(func() {
		r.targets = lru.New(
			lru.WithAge[smartFloodKey, *smartFloodAttempts](int64(floodWindow.Seconds())),
			lru.WithUpdateAgeOnGet[smartFloodKey, *smartFloodAttempts](),
			lru.WithSize[smartFloodKey, *smartFloodAttempts](smart.MinTargetsLimit),
		)
	})
	return r.targets
}

func (r *smartFloodRetries) lookup(key smartFloodKey) *smartFloodAttempts {
	attempts, _ := r.cache().Get(key)
	return attempts
}

func (r *smartFloodRetries) record(key smartFloodKey, proxies []C.Proxy) {
	a, _ := r.cache().GetOrStore(key, func() *smartFloodAttempts {
		return &smartFloodAttempts{nodes: make(map[string]struct{})}
	})
	a.mu.Lock()
	defer a.mu.Unlock()
	for _, p := range proxies {
		a.nodes[p.Name()] = struct{}{}
	}
}

func (r *smartFloodRetries) clear(key smartFloodKey) {
	r.cache().Delete(key)
}

func (a *smartFloodAttempts) preferUntried(proxies []C.Proxy) []C.Proxy {
	a.mu.Lock()
	defer a.mu.Unlock()
	var tried []C.Proxy
	untried := proxies[:0]
	for _, p := range proxies {
		if _, seen := a.nodes[p.Name()]; seen {
			tried = append(tried, p)
			continue
		}
		untried = append(untried, p)
	}
	if len(untried) == 0 {
		// Every eligible exit has had its turn. Start the next pass in normal order.
		a.nodes = make(map[string]struct{})
	}
	return append(untried, tried...)
}
