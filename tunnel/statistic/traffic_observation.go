package statistic

import (
	"encoding/json"
	"sort"
	"sync/atomic"
	"time"

	"github.com/metacubex/mihomo/common/utils"
	"github.com/metacubex/mihomo/component/smartexternal"
	C "github.com/metacubex/mihomo/constant"
	"github.com/metacubex/mihomo/log"
)

// Primitive measurements only. Service classification and peak/quiet-time
// aggregation belong to the external consumer, never the routing machinery.
// Reuse the manager's one-second ticker; batch on the existing collector cadence.
const trafficObservationReportInterval = 30 * time.Second

type trafficObservationWindow struct {
	FirstFlow   uint64 `json:"first_download_flow,omitempty"`
	LastFlow    uint64 `json:"last_download_flow,omitempty"`
	Sequence    uint64 `json:"sequence"`
	Start       string `json:"start"`
	At          string `json:"at"`
	Duration    string `json:"duration"`
	Upload      int64  `json:"upload"`
	Download    int64  `json:"download"`
	Connections uint64 `json:"connections"`
}

type trafficObservationPart struct {
	ConfigurationID string                     `json:"configuration_id,omitempty"`
	RuntimeID       string                     `json:"runtime_id"`
	BatchSequence   uint64                     `json:"batch_sequence"`
	PartIndex       uint64                     `json:"part_index"`
	PartCount       uint64                     `json:"part_count"`
	Chains          []string                   `json:"chains,omitempty"`
	Windows         []trafficObservationWindow `json:"windows"`
}

type trafficObservationEvent struct {
	SchemaVersion int                    `json:"schema_version"`
	Event         string                 `json:"event"`
	At            string                 `json:"at"`
	CoreVersion   string                 `json:"core_version"`
	AddressFamily string                 `json:"address_family,omitempty"`
	SourceIP      string                 `json:"source_ip,omitempty"`
	Destination   string                 `json:"destination,omitempty"`
	Network       string                 `json:"network,omitempty"`
	Traffic       trafficObservationPart `json:"traffic"`
}

type trafficObservationFlow struct {
	ordinal          uint64
	info             *TrackerInfo
	key              string
	upload, download int64
}

type trafficObservationCell struct {
	firstFlow, lastFlow uint64
	event               trafficObservationEvent
	upload, download    int64
	connections         uint64
}

type trafficObservation struct {
	nextFlow         uint64
	runtimeID        string
	lastAt, reportAt time.Time
	sequence, batch  uint64
	flows            map[string]*trafficObservationFlow
	cells            map[string]*trafficObservationCell
	pending          map[string]*trafficObservationCell
	sink             func(trafficObservationEvent)
}

func newTrafficObservation(now time.Time) *trafficObservation {
	return &trafficObservation{runtimeID: utils.NewUUIDV4().String(), lastAt: now, reportAt: now,
		flows: map[string]*trafficObservationFlow{}, cells: map[string]*trafficObservationCell{}, pending: map[string]*trafficObservationCell{},
		sink: func(e trafficObservationEvent) {
			if data, err := json.Marshal(e); err == nil {
				log.Debugln("[TrafficSample] %s", data)
			}
		}}
}

func (o *trafficObservation) join(info *TrackerInfo) {
	m := info.Metadata
	if m == nil || m.Type == C.INNER || m.NetWork != C.TCP && m.NetWork != C.UDP {
		return
	}
	host, source, family := smartexternal.TrafficScope(m)
	e := trafficObservationEvent{SchemaVersion: 1, Event: "traffic_sample", CoreVersion: C.Version,
		Destination: host, SourceIP: source, Network: m.NetWork.String(), AddressFamily: family}
	e.Traffic.Chains = append([]string(nil), info.Chain...)
	e.Traffic.ConfigurationID = m.ObservationConfigurationID
	identity, _ := json.Marshal([]any{e.SourceIP, e.Destination, e.Network, e.AddressFamily, e.Traffic.ConfigurationID, e.Traffic.Chains})
	key := string(identity)
	if o.cells[key] == nil {
		o.cells[key] = &trafficObservationCell{event: e}
	}
	o.nextFlow++
	o.flows[info.UUID.String()] = &trafficObservationFlow{ordinal: o.nextFlow, info: info, key: key}
}

func (o *trafficObservation) capture(f *trafficObservationFlow) {
	c := o.pending[f.key]
	if c == nil {
		c = &trafficObservationCell{event: o.cells[f.key].event}
		o.pending[f.key] = c
	}
	up, down := f.info.UploadTotal.Load(), f.info.DownloadTotal.Load()
	if down > f.download {
		if c.firstFlow == 0 || f.ordinal < c.firstFlow {
			c.firstFlow = f.ordinal
		}
		if f.ordinal > c.lastFlow {
			c.lastFlow = f.ordinal
		}
	}
	c.upload += up - f.upload
	c.download += down - f.download
	c.connections++
	f.upload, f.download = up, down
}

func (o *trafficObservation) leave(id string) {
	if f := o.flows[id]; f != nil {
		o.capture(f)
		delete(o.flows, id)
	}
}

func (o *trafficObservation) sample(now time.Time) []trafficObservationEvent {
	if now.Sub(o.lastAt) <= 0 {
		return nil
	}
	for _, f := range o.flows {
		o.capture(f)
	}
	o.sequence++
	for key, c := range o.pending {
		w := trafficObservationWindow{FirstFlow: c.firstFlow, LastFlow: c.lastFlow, Sequence: o.sequence, Start: o.lastAt.Format(time.RFC3339Nano), At: now.Format(time.RFC3339Nano), Duration: now.Sub(o.lastAt).String(), Upload: c.upload, Download: c.download, Connections: c.connections}
		o.cells[key].event.Traffic.Windows = append(o.cells[key].event.Traffic.Windows, w)
	}
	o.pending = map[string]*trafficObservationCell{}
	o.lastAt = now
	if now.Sub(o.reportAt) < trafficObservationReportInterval {
		return nil
	}
	o.batch++
	keys := make([]string, 0, len(o.cells))
	for key, c := range o.cells {
		if len(c.event.Traffic.Windows) > 0 {
			keys = append(keys, key)
		}
	}
	sort.Strings(keys)
	var events []trafficObservationEvent
	for _, key := range keys {
		events = append(events, o.cells[key].event)
	}
	if len(events) == 0 {
		events = append(events, trafficObservationEvent{SchemaVersion: 1, Event: "traffic_sample", CoreVersion: C.Version, Traffic: trafficObservationPart{Windows: []trafficObservationWindow{}}})
	}
	for i := range events {
		e := &events[i]
		e.At = now.Format(time.RFC3339Nano)
		e.Traffic.RuntimeID = o.runtimeID
		e.Traffic.BatchSequence = o.batch
		e.Traffic.PartIndex = uint64(i)
		e.Traffic.PartCount = uint64(len(events))
	}
	// Retain identity only for open flows; samples leave memory after each batch.
	next := map[string]*trafficObservationCell{}
	for _, f := range o.flows {
		if next[f.key] == nil {
			e := o.cells[f.key].event
			e.Traffic.Windows = nil
			next[f.key] = &trafficObservationCell{event: e}
		}
	}
	o.cells = next
	o.reportAt = now
	return events
}

var smartTrafficObservationEnabled atomic.Bool

func SmartTrafficObservationEnabled() bool {
	return smartTrafficObservationEnabled.Load()
}

func SetSmartTrafficObservation(enabled bool) {
	DefaultManager.trafficMu.Lock()
	defer DefaultManager.trafficMu.Unlock()
	if SmartTrafficObservationEnabled() == enabled {
		return
	}
	if enabled {
		now := time.Now()
		if o := DefaultManager.trafficObservation; o != nil {
			o.lastAt, o.reportAt = now, now
		} else {
			DefaultManager.trafficObservation = newManagerTrafficObservation(now)
		}
	} else if o := DefaultManager.trafficObservation; o != nil {
		clearTrafficObservation(o)
	}
	smartTrafficObservationEnabled.Store(enabled)
}

func clearTrafficObservation(o *trafficObservation) {
	o.flows = make(map[string]*trafficObservationFlow)
	o.cells = make(map[string]*trafficObservationCell)
	o.pending = make(map[string]*trafficObservationCell)
}

func (m *Manager) observeTrafficJoin(c Tracker) {
	m.trafficMu.Lock()
	defer m.trafficMu.Unlock()
	if !SmartTrafficObservationEnabled() {
		return
	}
	if m.trafficObservation == nil {
		m.trafficObservation = newManagerTrafficObservation(time.Now())
	}
	m.trafficObservation.join(c.Info())
}

func (m *Manager) observeTrafficLeave(c Tracker) {
	m.trafficMu.Lock()
	defer m.trafficMu.Unlock()
	if m.trafficObservation != nil {
		m.trafficObservation.leave(c.ID())
	}
}

func (m *Manager) observeTrafficSample(now time.Time) {
	m.trafficMu.Lock()
	o := m.trafficObservation
	var events []trafficObservationEvent
	if o != nil && SmartTrafficObservationEnabled() {
		events = o.sample(now)
	}
	m.trafficMu.Unlock()
	// No logging or disk I/O while a relay is joining or leaving the sampler.
	for _, e := range events {
		o.sink(e)
		// The full registered chain is now known. Observe only; no routing
		// candidate, winner cache or learned weight is changed.
		identity := smartexternal.Default.Identity()
		if e.Traffic.ConfigurationID != identity.ConfigurationID {
			continue
		}
		decision := smartexternal.Default.Observe(smartexternal.Scope{Identity: identity, SourceIP: e.SourceIP, Host: e.Destination, Network: e.Network, AddressFamily: e.AddressFamily, Chains: e.Traffic.Chains}, now)
		if decision != nil {
			if data, err := json.Marshal(decision); err == nil {
				log.Debugln("[SmartExternalReward] %s", data)
			}
		}
	}
}

func newManagerTrafficObservation(now time.Time) *trafficObservation {
	o := newTrafficObservation(now)
	o.runtimeID = smartexternal.Default.Identity().RuntimeID
	return o
}
