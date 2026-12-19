package smart

import (
	"encoding/json"
	"math"
	"os"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/metacubex/mihomo/common/cmd"
	"github.com/metacubex/mihomo/common/lru"
	"github.com/metacubex/mihomo/common/xsync"
	C "github.com/metacubex/mihomo/constant"
	"github.com/metacubex/mihomo/log"
)

const (
	MaxTargetsLimit     = 5000
	MinTargetsLimit     = 500
	MaxBatchThreshLimit = 300
	MinBatchThreshLimit = 50
)

var (
	targetCache *lru.LruCache[string, string]

	unwrapCache *lru.LruCache[string, UnwrapMap]

	recordCache *lru.LruCache[string, *AtomicStatsRecord]

	dbResultCache *lru.LruCache[string, map[string][]byte]

	blockedNodesCache *lru.LruCache[string, map[string]bool]

	hostStatusCache *lru.LruCache[string, *HostStatus]

	globalCacheParams struct {
		BatchSaveThreshold int
		MaxTargets         int
		LastMemoryUsage    float64
		mutex              sync.RWMutex
	}
)

var (
	dbResultRefreshFlags     xsync.Map[string, bool]
	blockedNodesRefreshFlags xsync.Map[string, bool]
)

type (
	UnwrapMap struct {
		EndpointID     string              `json:"-"`
		Proxies        []string            `json:"proxies,omitempty"`
		Ref            string              `json:"ref,omitempty"`
		SelectedAt     time.Time           `json:"-"`
		EligibleHigher map[string]struct{} `json:"-"`
	}

	NodesWithWeights struct {
		Nodes   []string  `json:"nodes"`
		Weights []float64 `json:"weights"`
	}

	NodeWithWeight struct {
		Node   string
		Weight float64
	}

	PrefetchMap struct {
		TCP         NodesWithWeights `json:"tcp,omitempty"`
		UDP         NodesWithWeights `json:"udp,omitempty"`
		UpdatedTime int64            `json:"updated_time,omitempty"`
	}
)

func InitCache() {
	globalCacheParams.mutex.Lock()
	defer globalCacheParams.mutex.Unlock()

	if unwrapCache != nil {
		return
	}

	globalCacheParams.BatchSaveThreshold = MinBatchThreshLimit
	globalCacheParams.MaxTargets = MinTargetsLimit

	targetCache = lru.New[string, string](
		lru.WithSize[string, string](globalCacheParams.MaxTargets/3),
		lru.WithAge[string, string](300),
		lru.WithStale[string, string](true),
	)

	unwrapCache = lru.New[string, UnwrapMap](
		lru.WithSize[string, UnwrapMap](globalCacheParams.MaxTargets/3),
		lru.WithAge[string, UnwrapMap](600),
		lru.WithStale[string, UnwrapMap](true),
	)

	recordCache = lru.New[string, *AtomicStatsRecord](
		lru.WithSize[string, *AtomicStatsRecord](globalCacheParams.MaxTargets/3),
		lru.WithAge[string, *AtomicStatsRecord](300),
		lru.WithStale[string, *AtomicStatsRecord](true),
	)

	dbResultCache = lru.New[string, map[string][]byte](
		lru.WithSize[string, map[string][]byte](globalCacheParams.MaxTargets/3),
		lru.WithAge[string, map[string][]byte](300),
		lru.WithStale[string, map[string][]byte](true),
	)

	blockedNodesCache = lru.New[string, map[string]bool](
		lru.WithSize[string, map[string]bool](globalCacheParams.MaxTargets/3),
		lru.WithAge[string, map[string]bool](300),
		lru.WithStale[string, map[string]bool](true),
	)

	hostStatusCache = lru.New[string, *HostStatus](
		lru.WithSize[string, *HostStatus](globalCacheParams.MaxTargets/3),
		lru.WithAge[string, *HostStatus](300),
		lru.WithStale[string, *HostStatus](true),
	)
}

func (s *Store) StorePrefetchResult(group, config string, target string, isUDP bool, proxyNames []string, weights []float64) {
	if target == "" || len(proxyNames) == 0 {
		return
	}

	var pm PrefetchMap
	nodeWeight := NodesWithWeights{Nodes: proxyNames, Weights: weights}

	if isUDP {
		pm.UDP = nodeWeight
	} else {
		pm.TCP = nodeWeight
	}
	pm.UpdatedTime = time.Now().Unix()

	data, err := json.Marshal(pm)
	if err != nil {
		return
	}

	s.AppendToGlobalQueue(StoreOperation{
		Type:   OpSavePrefetch,
		Group:  group,
		Config: config,
		Target: target,
		Data:   data,
	})
}

func (s *Store) GetPrefetchResult(group, config string, target string, isUDP bool) ([]string, []float64) {
	if target == "" {
		return nil, nil
	}

	loadPM := func(pathPrefix string) (PrefetchMap, bool) {
		rawResult, err := s.GetSubBytesByPath(pathPrefix)
		if err != nil {
			return PrefetchMap{}, false
		}
		for _, data := range rawResult {
			var pm PrefetchMap
			if json.Unmarshal(data, &pm) == nil {
				return pm, true
			}
		}
		return PrefetchMap{}, false
	}

	pick := func(pm PrefetchMap) ([]string, []float64) {
		var res NodesWithWeights
		if isUDP {
			res = pm.UDP
		} else {
			res = pm.TCP
		}
		if len(res.Nodes) > 0 && len(res.Weights) == len(res.Nodes) {
			return res.Nodes, res.Weights
		}
		return nil, nil
	}

	if pm, ok := loadPM(FormatDBKey(KeyTypePrefetch, config, group, target)); ok {
		if nodes, weights := pick(pm); nodes != nil {
			return nodes, weights
		}
	}

	return nil, nil
}

// RouteID identifies a physical route across subscription renames.
func RouteID(p C.Proxy) string {
	if route, ok := p.(interface{ SmartRouteID() string }); ok {
		return route.SmartRouteID()
	}
	return p.Name()
}

func (s *Store) StoreUnwrapResult(group, config string, target string, proxies []C.Proxy) {
	if target == "" || len(proxies) == 0 {
		return
	}

	names := make([]string, len(proxies))
	for i, p := range proxies {
		names[i] = p.Name()
	}

	targetKey := FormatDBKey(config, group, target)
	unwrapCache.SetIf(targetKey, UnwrapMap{Proxies: names, EndpointID: RouteID(proxies[0])}, func(current UnwrapMap, expires time.Time, found bool) bool {
		return !found || len(current.Proxies) == 0 || (expires.Before(time.Now()) && current.SelectedAt.IsZero())
	})
}

func (s *Store) GetUnwrapResult(group, config, target string) (proxies []string, expired bool) {
	entry, expired := s.GetUnwrapEntry(group, config, target)
	return entry.Proxies, expired
}

// GetUnwrapEntry returns an immutable snapshot of the cached selection.
func (s *Store) GetUnwrapEntry(group, config, target string) (UnwrapMap, bool) {
	if target == "" {
		return UnwrapMap{}, false
	}

	targetKey := FormatDBKey(config, group, target)
	if value, expireTime, found := unwrapCache.GetWithExpire(targetKey); found {
		if len(value.Proxies) > 0 {
			return value, expireTime.Before(time.Now())
		}
	}

	return UnwrapMap{}, false
}

// CommitTCPWinner publishes only against the same selection observed before dialing.
func (s *Store) CommitTCPWinner(group, config, target string, selected []string, name string, at time.Time, higher map[string]struct{}) bool {
	return s.PublishTCPWinner(group, config, target, selected, name, at, higher) != nil
}

func (s *Store) PublishTCPWinner(group, config, target string, selected []string, name string, at time.Time, higher map[string]struct{}) []string {
	return s.PublishWinner(group, config, target, selected, name, at, higher)
}

// PublishWinner 仅在选路快照未变化时发布已交付的出口，返回不可变的缓存身份。
func (s *Store) PublishWinner(group, config, target string, selected []string, name string, at time.Time, higher map[string]struct{}) []string {
	return s.PublishRouteWinner(group, config, target, selected, name, "", at, higher)
}

func (s *Store) PublishRouteWinner(group, config, target string, selected []string, name, endpoint string, at time.Time, higher map[string]struct{}) []string {
	if target == "" {
		return nil
	}
	next := UnwrapMap{EndpointID: endpoint, Proxies: []string{name}, SelectedAt: at, EligibleHigher: higher}
	if unwrapCache.SetIf(FormatDBKey(config, group, target), next, func(current UnwrapMap, _ time.Time, _ bool) bool {
		if len(selected) == 0 || len(current.Proxies) == 0 {
			return len(selected) == len(current.Proxies)
		}
		return &selected[0] == &current.Proxies[0]
	}) {
		return next.Proxies
	}
	return nil
}

func (s *Store) DeleteUnwrapResult(group, config string, target string) {
	if target == "" {
		return
	}

	unwrapCache.Delete(FormatDBKey(config, group, target))
}

// InvalidateUnwrapResult only removes the entry returned to this selection.
func (s *Store) InvalidateUnwrapResult(group, config, target string, selected []string) bool {
	if target == "" || len(selected) == 0 {
		return false
	}
	var removed bool
	unwrapCache.DeleteIf(FormatDBKey(config, group, target), func(current UnwrapMap) bool {
		removed = len(current.Proxies) != 0 && &current.Proxies[0] == &selected[0]
		return removed
	})
	return removed
}

func (s *Store) UpdateBlockedNodesCache(group, config string, updates map[string]*NodeState) {
	cacheKey := FormatDBKey(config, group)
	blocked, _, _ := blockedNodesCache.GetWithExpire(cacheKey)

	newBlocked := make(map[string]bool, len(blocked)+len(updates))
	for k, v := range blocked {
		newBlocked[k] = v
	}

	now := time.Now().Unix()

	for node, state := range updates {
		if state == nil {
			continue
		}
		if state.BlockedUntil > 0 && state.BlockedUntil > now {
			newBlocked[node] = true
		} else {
			delete(newBlocked, node)
		}
	}

	blockedNodesCache.Set(cacheKey, newBlocked)
}

func (s *Store) loadBlockedNodes(group, config string) map[string]bool {
	cacheKey := FormatDBKey(config, group)
	stateData, err := s.GetNodeStates(group, config)
	if err != nil {
		return nil
	}
	now := time.Now().Unix()
	blockedNodes := make(map[string]bool)

	for nodeName, data := range stateData {
		var state NodeState
		if json.Unmarshal(data, &state) == nil {
			if state.BlockedUntil > 0 && state.BlockedUntil > now {
				blockedNodes[nodeName] = true
			}
		}
	}

	blockedNodesCache.Set(cacheKey, blockedNodes)
	return blockedNodes
}

func (s *Store) GetBlockedNodes(group, config string) map[string]bool {
	cacheKey := FormatDBKey(config, group)
	if cached, expireTime, ok := blockedNodesCache.GetWithExpire(cacheKey); ok {
		if expireTime.Before(time.Now()) {
			if _, loading := blockedNodesRefreshFlags.LoadOrStore(cacheKey, true); !loading {
				go func() {
					defer blockedNodesRefreshFlags.Delete(cacheKey)
					s.loadBlockedNodes(group, config)
				}()
			}
		}
		return cached
	}
	return s.loadBlockedNodes(group, config)
}

func (s *Store) AdjustCacheParameters() {
	memoryUsage := GetSystemMemoryUsage()

	globalCacheParams.mutex.Lock()
	defer globalCacheParams.mutex.Unlock()

	isFirstRun := globalCacheParams.LastMemoryUsage == 0
	needAdjust := isFirstRun

	if !isFirstRun {
		memoryChanged := math.Abs(memoryUsage-globalCacheParams.LastMemoryUsage) > 0.05
		needAdjust = memoryChanged
	}

	globalCacheParams.LastMemoryUsage = memoryUsage

	if !needAdjust && !isFirstRun {
		return
	}

	if memoryUsage > 0.9 {
		globalCacheParams.MaxTargets = MinTargetsLimit
		globalCacheParams.BatchSaveThreshold = MinBatchThreshLimit
	} else {
		adjustFactor := (1 - memoryUsage) * 0.5
		globalCacheParams.MaxTargets = MinTargetsLimit + int(float64(MaxTargetsLimit-MinTargetsLimit)*adjustFactor)
		globalCacheParams.BatchSaveThreshold = MinBatchThreshLimit + int(float64(MaxBatchThreshLimit-MinBatchThreshLimit)*adjustFactor)
	}

	log.Infoln("[SmartStore] Parameters adjusted: MaxTargets=%d, BatchThreshold=%d",
		globalCacheParams.MaxTargets,
		globalCacheParams.BatchSaveThreshold)

	cacheSize := globalCacheParams.MaxTargets / 4
	targetCache.SetMaxSize(cacheSize)
	unwrapCache.SetMaxSize(cacheSize)
	recordCache.SetMaxSize(cacheSize)
	dbResultCache.SetMaxSize(cacheSize)
	blockedNodesCache.SetMaxSize(cacheSize)
	hostStatusCache.SetMaxSize(cacheSize)
	go s.FlushQueue(true)
}

func (s *Store) clearCache(level string, config string, group string) {
	s.FlushQueue(true)

	if level == "all" {
		targetCache.Clear()
		unwrapCache.Clear()
		recordCache.Clear()
		dbResultCache.Clear()
		blockedNodesCache.Clear()
		hostStatusCache.Clear()
		return
	}

	targetCache.Clear()

	if level == "config" {
		unwrapCache.RemoveByKeyPrefix(FormatDBKey(config) + "/")
		recordCache.RemoveByKeyPrefix(FormatDBKey(KeyTypeStats, config) + "/")
		for _, kt := range []string{KeyTypeStats, KeyTypeNode, KeyTypePrefetch, KeyTypeRanking, KeyTypeHostFailures} {
			dbResultCache.RemoveByKeyPrefix(FormatDBKey(kt, config) + "/")
		}
		blockedNodesCache.RemoveByKeyPrefix(FormatDBKey(config) + "/")
		hostStatusCache.RemoveByKeyPrefix(FormatDBKey(KeyTypeHostFailures, config) + "/")
	} else if level == "group" {
		groupKey := FormatDBKey(config, group) // "smart/{config}/{group}"
		unwrapCache.RemoveByKeyPrefix(groupKey + "/")
		recordCache.RemoveByKeyPrefix(FormatDBKey(KeyTypeStats, config, group) + "/")
		for _, kt := range []string{KeyTypeStats, KeyTypeNode, KeyTypePrefetch, KeyTypeRanking, KeyTypeHostFailures} {
			dbResultCache.Delete(FormatDBKey(kt, config, group))
		}
		blockedNodesCache.Delete(groupKey)
		hostStatusCache.RemoveByKeyPrefix(FormatDBKey(KeyTypeHostFailures, config, group) + "/")
	}
}

func GetBatchSaveThreshold() int {
	globalCacheParams.mutex.RLock()
	defer globalCacheParams.mutex.RUnlock()

	if globalCacheParams.BatchSaveThreshold <= 0 {
		return MinBatchThreshLimit
	}

	return globalCacheParams.BatchSaveThreshold
}

func GetSystemMemoryUsage() float64 {
	total, available := systemMemory()
	if total > 0 {
		used := total - available
		return math.Min(used/total, 1.0)
	}
	return 0.5
}

// systemMemory answers from procfs on Linux and Android, so an adjustment costs no fork.
func systemMemory() (total, available float64) {
	if data, err := os.ReadFile("/proc/meminfo"); err == nil {
		return parseMemInfo(data)
	}
	if runtime.GOOS == "windows" {
		return parseWmic("TotalVisibleMemorySize"), parseWmic("FreePhysicalMemory")
	}
	return 0, 0
}

func parseMemInfo(data []byte) (total, available float64) {
	for _, line := range strings.Split(string(data), "\n") {
		name, value, ok := strings.Cut(line, ":")
		if !ok {
			continue
		}
		switch name {
		case "MemTotal":
			total = memInfoKB(value)
		case "MemAvailable":
			available = memInfoKB(value)
		}
	}
	return total, available
}

func memInfoKB(value string) float64 {
	fields := strings.Fields(value)
	if len(fields) == 0 {
		return 0
	}
	kb, err := strconv.ParseFloat(strings.TrimSuffix(fields[0], "kB"), 64)
	if err != nil {
		return 0
	}
	return kb / 1024.0
}

func parseWmic(field string) float64 {
	output, err := cmd.ExecCmd("wmic OS get " + field)
	if err != nil {
		return 0
	}
	lines := strings.Split(output, "\n")
	if len(lines) < 2 {
		return 0
	}
	kb, err := strconv.ParseFloat(strings.TrimSpace(lines[1]), 64)
	if err != nil {
		return 0
	}
	return kb / 1024.0
}
