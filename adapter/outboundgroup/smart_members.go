package outboundgroup

import (
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"fmt"
	"slices"
	"sort"
	"strings"
	"sync"

	"github.com/metacubex/mihomo/component/smart"
	C "github.com/metacubex/mihomo/constant"
)

type smartMemberIndex struct {
	auditOnce      sync.Once
	unique, poolID int
	scopeOnce      sync.Once
	scope          string
	all            []C.Proxy
	byName         map[string]C.Proxy
	ids            map[string]string
}

// Identify the actual set of exits, independent of order, aliases and labels.
// This truncated checksum is for diagnostics only, never cache validation.
func (index *smartMemberIndex) poolAudit(m *C.Metadata, pool int) map[string]int {
	index.auditOnce.Do(func() {
		ids := make([]string, 0, len(index.ids))
		for _, id := range index.ids {
			ids = append(ids, id)
		}
		sort.Strings(ids)
		ids = slices.Compact(ids)
		index.unique = len(ids)
		h := sha256.New()
		for _, id := range ids {
			fmt.Fprintf(h, "%q;", id)
		}
		index.poolID = int(binary.BigEndian.Uint32(h.Sum(nil)) >> 1)
	})
	a := map[string]int{"members": len(index.all), "exits": index.unique, "pool_id": index.poolID, "pool": pool}
	if streamScope(m) != "" {
		a["video_cdn"] = 1
	}
	return a
}

func (s *Smart) indexMembers(all []C.Proxy) *smartMemberIndex {
	if len(all) < maxSelected {
		return nil
	}
	return s.routes(all)
}

// The same immutable snapshot supplies ranking, cache validation and audit.
// Only dynamic groups need a digest of the complete membership.
func (index *smartMemberIndex) generation() string {
	index.scopeOnce.Do(func() {
		names := make([]string, 0, len(index.ids))
		for name := range index.ids {
			names = append(names, name)
		}
		sort.Strings(names)
		h := sha256.New()
		for _, name := range names {
			fmt.Fprintf(h, "%q:%q;", name, index.ids[name])
		}
		index.scope = hex.EncodeToString(h.Sum(nil)[:12])
	})
	return index.scope
}

func (s *Smart) routes(all []C.Proxy) *smartMemberIndex {
	matches := func(index *smartMemberIndex) bool {
		return index != nil && sameRecoveryMembers(index.all, all)
	}
	if index := s.memberIndex.Load(); matches(index) {
		return index
	}
	s.memberIndexMu.Lock()
	defer s.memberIndexMu.Unlock()
	if index := s.memberIndex.Load(); matches(index) {
		return index
	}
	// GroupBase publishes a new array when membership changes. The index owns
	// the slice so its address cannot be reused while this snapshot is cached.
	index := &smartMemberIndex{all: all, byName: make(map[string]C.Proxy, len(all)), ids: make(map[string]string, len(all))}
	for _, p := range all {
		index.byName[p.Name()] = p
		index.ids[p.Name()] = routeID(p)
	}
	s.memberIndex.Store(index)
	return index
}

// Use the request snapshot even when a subscription refresh races selection.
func (s *Smart) memberIDs(pool []C.Proxy) func(C.Proxy) string {
	if idx := s.indexMembers(pool); idx != nil {
		return func(p C.Proxy) string { return idx.ids[p.Name()] }
	}
	return routeID
}

// Manual blocks follow display names. Automatic failures follow the route.
func hostFailure(failures map[string]int, name, id string) int {
	if failures[name] == blockCodeManual {
		return blockCodeManual
	}
	return failures[id]
}

func matchesWinner(p C.Proxy, endpoint string) bool {
	id := routeID(p)
	return id == endpoint || endpoint == "" && id == p.Name()
}

func scoreTarget(m *C.Metadata) string {
	if m.SmartRouteScope == "" {
		return m.SmartTarget
	}
	// The generation guards in-flight observations only. Persistence keys
	// use purpose and endpoint so unrelated provider edits keep their history.
	_, purpose, _ := strings.Cut(m.SmartRouteScope, "-")
	return "route-v1-" + purpose + "@" + m.SmartTarget
}

func routeID(p C.Proxy) string { return smart.RouteID(p) }

// Resolve weights against this request's eligible snapshot, never against
// the latest subscription while an old selection is still in flight.
func (s *Smart) rankedNames(m *C.Metadata, udp bool, pool []C.Proxy) ([]string, []float64) {
	ids, weights := s.freshCandidateNames(scoreTarget(m), udp)
	if len(ids) == 0 {
		return ids, weights
	}
	return s.resolveRankedRoutes(ids, weights, pool)
}

func (s *Smart) resolveRankedRoutes(ids []string, weights []float64, pool []C.Proxy) ([]string, []float64) {
	idFor := s.memberIDs(pool)
	byID := make(map[string]string, len(pool))
	for _, p := range pool {
		id := idFor(p)
		if _, ok := byID[id]; !ok {
			byID[id] = p.Name()
		}
	}
	var names []string
	var scores []float64
	for i, id := range ids {
		if name, ok := byID[id]; ok && i < len(weights) {
			names = append(names, name)
			scores = append(scores, weights[i])
		}
	}
	return names, scores
}
