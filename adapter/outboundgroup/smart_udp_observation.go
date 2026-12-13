package outboundgroup

import (
	"encoding/json"
	"net"
	"sync"
	"time"

	"github.com/metacubex/mihomo/common/utils"
	"github.com/metacubex/mihomo/component/smartexternal"
	C "github.com/metacubex/mihomo/constant"
	"github.com/metacubex/mihomo/log"
	"github.com/metacubex/mihomo/tunnel/statistic"
)

const smartUDPReplyObservationDelay = 5 * time.Second

type smartUDPEvent struct {
	SchemaVersion   int       `json:"schema_version"`
	At              time.Time `json:"at"`
	Event           string    `json:"event"`
	CoreVersion     string    `json:"core_version"`
	RuntimeID       string    `json:"runtime_id"`
	ConfigurationID string    `json:"configuration_id,omitempty"`
	FlowID          string    `json:"flow_id"`
	TrackerID       string    `json:"tracker_id,omitempty"`
	Group           string    `json:"group"`
	Node            string    `json:"node"`
	Target          string    `json:"target"`
	Destination     string    `json:"destination"`
	Network         string    `json:"network"`
	AddressFamily   string    `json:"address_family"`
	SourceIP        string    `json:"source_ip,omitempty"`
	DestinationPort uint16    `json:"destination_port"`
	UploadedBytes   *int64    `json:"uploaded_bytes,omitempty"`
	DownloadedBytes *int64    `json:"downloaded_bytes,omitempty"`
	ReplyLatency    string    `json:"reply_latency,omitempty"`
}

type observedSmartUDPConn struct {
	C.PacketConn
	metadata *C.Metadata
	base     smartUDPEvent
	emit     func(smartUDPEvent)

	mu         sync.Mutex
	firstWrite time.Time
	sent       int64
	replied    bool
	closed     bool
	replyTimer *time.Timer
}

func observeSmartUDP(conn C.PacketConn, metadata *C.Metadata, group, node, flowID string, emit func(smartUDPEvent)) C.PacketConn {
	if flowID == "" {
		flowID = utils.NewUUIDV4().String()
	}
	host, source, family := smartexternal.TrafficScope(metadata)
	c := &observedSmartUDPConn{PacketConn: conn, metadata: metadata, emit: emit, base: smartUDPEvent{
		SchemaVersion: 1, CoreVersion: C.Version, RuntimeID: smartexternal.Default.Identity().RuntimeID,
		ConfigurationID: metadata.ObservationConfigurationID, FlowID: flowID,
		Group: group, Node: node, Target: metadata.SmartTarget, Destination: host,
		Network: "udp", AddressFamily: family, SourceIP: source, DestinationPort: metadata.DstPort,
	}}
	c.event("association_opened", nil, nil)
	return c
}

func logSmartUDPEvent(event smartUDPEvent) {
	data, err := json.Marshal(event)
	if err != nil {
		log.Warnln("[SmartObservation] encode observation: %v", err)
		return
	}
	log.Debugln("[SmartObservation] %s", data)
}

// event is called under mu after the connection has been published.
func (c *observedSmartUDPConn) event(kind string, up, down *int64) {
	e := c.base
	e.At, e.Event = time.Now(), kind
	e.UploadedBytes, e.DownloadedBytes = up, down
	if kind == "first_reply" && !c.firstWrite.IsZero() {
		e.ReplyLatency = e.At.Sub(c.firstWrite).String()
	}
	c.emit(e)
}

func (c *observedSmartUDPConn) write(n int64) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closed {
		return
	}
	if c.firstWrite.IsZero() {
		c.firstWrite = time.Now()
		c.event("first_write", &n, nil)
	}
	c.sent += n
	if c.replied || c.base.DestinationPort != 443 || c.sent < 128 || c.replyTimer != nil {
		return
	}
	c.replyTimer = time.AfterFunc(time.Until(c.firstWrite.Add(smartUDPReplyObservationDelay)), func() {
		c.mu.Lock()
		defer c.mu.Unlock()
		if !c.closed && !c.replied {
			up, down := c.sent, int64(0)
			c.event("no_reply", &up, &down)
		}
	})
}

func (c *observedSmartUDPConn) reply(n int64) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closed || c.replied {
		return
	}
	c.replied = true
	if c.replyTimer != nil {
		c.replyTimer.Stop()
	}
	c.event("first_reply", nil, &n)
}

func (c *observedSmartUDPConn) WriteTo(data []byte, addr net.Addr) (int, error) {
	n, err := c.PacketConn.WriteTo(data, addr)
	if err == nil {
		c.write(int64(n))
	}
	return n, err
}

func (c *observedSmartUDPConn) ReadFrom(data []byte) (int, net.Addr, error) {
	n, addr, err := c.PacketConn.ReadFrom(data)
	if err == nil {
		c.reply(int64(n))
	}
	return n, addr, err
}

func (c *observedSmartUDPConn) WaitReadFrom() ([]byte, func(), net.Addr, error) {
	data, put, addr, err := c.PacketConn.WaitReadFrom()
	if err == nil {
		c.reply(int64(len(data)))
	}
	return data, put, addr, err
}

func (c *observedSmartUDPConn) Close() error {
	c.mu.Lock()
	if !c.closed {
		c.closed = true
		if c.replyTimer != nil {
			c.replyTimer.Stop()
		}
		var up, down *int64
		if tracker := statistic.DefaultManager.Get(c.metadata.UUID); tracker != nil {
			c.base.TrackerID = tracker.ID()
			info := tracker.Info()
			u, d := info.UploadTotal.Load(), info.DownloadTotal.Load()
			up, down = &u, &d
		}
		c.event("association_closed", up, down)
	}
	c.mu.Unlock()
	return c.PacketConn.Close()
}

func (c *observedSmartUDPConn) Upstream() any { return c.PacketConn }
func (c *observedSmartUDPConn) WriterReplaceable() bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.replied && !c.firstWrite.IsZero()
}
func (c *observedSmartUDPConn) ReaderReplaceable() bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.replied
}
