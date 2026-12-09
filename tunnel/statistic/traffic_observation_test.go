package statistic

import (
	"encoding/json"
	"net/netip"
	"os"
	"testing"
	"time"

	"github.com/metacubex/mihomo/common/utils"
	C "github.com/metacubex/mihomo/constant"
)

func trafficContractInfo(source, host string, network C.NetWork) *TrackerInfo {
	return &TrackerInfo{UUID: utils.NewUUIDV4(), Metadata: &C.Metadata{Type: C.TUN, NetWork: network, SrcIP: netip.MustParseAddr(source), Host: host}, Chain: C.Chain{"exit", "smart"}}
}

func TestTrafficObservationAlignedBurstAndQuietFixture(t *testing.T) {
	start := time.Date(2026, 12, 5, 16, 39, 0, 123456789, time.FixedZone("Asia/Shanghai", 8*3600))
	o := newTrafficObservation(start)
	a := trafficContractInfo("192.0.2.10", "www.figma.com", C.TCP)
	b := trafficContractInfo("192.0.2.10", "static.figma.com", C.UDP)
	c := trafficContractInfo("192.0.2.11", "static.figma.com", C.TCP)
	o.join(a)
	o.join(b)
	o.join(c)
	var events []trafficObservationEvent
	for sec := 1; sec <= 30; sec++ {
		if sec == 1 {
			a.DownloadTotal.Add(8_000_000)
			b.DownloadTotal.Add(12_000_000)
			c.DownloadTotal.Add(50_000_000)
		}
		if sec == 2 {
			a.DownloadTotal.Add(10_000_000)
		}
		events = append(events, o.sample(start.Add(time.Duration(sec)*time.Second))...)
	}
	if len(events) != 3 {
		t.Fatalf("events=%+v", events)
	}
	for i, e := range events {
		if e.Traffic.PartCount != 3 || e.Traffic.PartIndex != uint64(i) || e.Traffic.BatchSequence != 1 || e.Traffic.RuntimeID == "" || len(e.Traffic.Windows) != 30 {
			t.Fatalf("frame=%+v", e)
		}
		for n, w := range e.Traffic.Windows {
			if w.Sequence != uint64(n+1) || w.Duration != "1s" || w.Connections != 1 {
				t.Fatalf("window=%+v", w)
			}
		}
		// Includes outer controller JSON escaping, under the existing 16 KiB
		// collector frame boundary at the production one-second cadence.
		data, _ := json.Marshal(e)
		frame, _ := json.Marshal(map[string]string{"type": "debug", "payload": "[TrafficSample] " + string(data)})
		if len(frame) >= 16<<10 {
			t.Fatalf("normal batch does not fit collector: %d", len(frame))
		}
	}
	if path := os.Getenv("MIHOMO_TRAFFIC_FIXTURE"); path != "" {
		data, _ := json.Marshal(events)
		if err := os.WriteFile(path, data, 0600); err != nil {
			t.Fatal(err)
		}
	}
}

func TestTrafficObservationShortFlowsCloseBeforeTickAndDoNotDoubleCount(t *testing.T) {
	start := time.Now()
	o := newTrafficObservation(start)
	a := trafficContractInfo("192.0.2.10", "static.figma.com", C.TCP)
	b := trafficContractInfo("192.0.2.10", "static.figma.com", C.TCP)
	o.join(a)
	o.join(b)
	a.DownloadTotal.Add(100)
	b.DownloadTotal.Add(200)
	o.leave(a.UUID.String())
	o.leave(a.UUID.String())
	for sec := 1; sec <= 30; sec++ {
		if sec == 2 {
			b.DownloadTotal.Add(400)
			o.leave(b.UUID.String())
		}
		events := o.sample(start.Add(time.Duration(sec) * time.Second))
		if sec == 30 {
			if len(events) != 1 || len(events[0].Traffic.Windows) != 2 {
				t.Fatalf("short flows=%+v", events)
			}
			w := events[0].Traffic.Windows
			if w[0].Download != 300 || w[0].Connections != 2 || w[1].Download != 400 || w[1].Connections != 1 {
				t.Fatalf("bytes lost/doubled=%+v", w)
			}
		}
	}
	if len(o.flows) != 0 || len(o.cells) != 0 {
		t.Fatal("closed flow identity retained after flush")
	}
	heartbeat := o.sample(start.Add(time.Minute))
	if len(heartbeat) != 1 || len(heartbeat[0].Traffic.Windows) != 0 || heartbeat[0].Traffic.BatchSequence != 2 {
		t.Fatalf("idle heartbeat=%+v", heartbeat)
	}
}

func TestTrafficObservationClockAndRuntimeIdentity(t *testing.T) {
	SetSmartTrafficObservation(true)
	t.Cleanup(func() { SetSmartTrafficObservation(false) })
	DefaultManager.trafficMu.Lock()
	initialized := DefaultManager.trafficObservation != nil
	DefaultManager.trafficMu.Unlock()
	if !initialized {
		t.Fatal("production clock must start with the manager, not first flow")
	}
	start := time.Now()
	o := newTrafficObservation(start)
	other := newTrafficObservation(start)
	if o.runtimeID == other.runtimeID {
		t.Fatal("runtime identities collide")
	}
	a := trafficContractInfo("192.0.2.10", "static.figma.com", C.TCP)
	o.join(a)
	a.DownloadTotal.Add(100)
	if got := o.sample(start); len(got) != 0 || o.sequence != 0 {
		t.Fatal("zero elapsed time produced rate")
	}
	for i := 1; i <= 30; i++ {
		o.sample(start.Add(time.Duration(i) * time.Second))
	}
	if o.sequence != 30 {
		t.Fatal("sequence not monotonic")
	}
	inner := trafficContractInfo("192.0.2.10", "internal.test", C.TCP)
	inner.Metadata.Type = C.INNER
	o.join(inner)
	if len(o.flows) != 1 {
		t.Fatal("internal tracker counted as another client flow")
	}
	// Sampling must not reset the underlying controller counters or close flags.
	if a.DownloadTotal.Load() != 100 {
		t.Fatal("observation changed tracker state")
	}
}
