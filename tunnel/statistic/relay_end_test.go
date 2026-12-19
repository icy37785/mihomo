package statistic

import (
	N "github.com/metacubex/mihomo/common/net"
	"io"
	"net"
	"testing"
	"time"
)

func TestRelayEndDirection(t *testing.T) {
	for _, upload := range []bool{true, false} {
		var info TrackerInfo
		a, b := net.Pipe()
		c, d := net.Pipe()
		done := make(chan struct{})
		go func() { N.RelayObserved(b, c, info.NoteRelayEnd); close(done) }()
		want := "upload_eof"
		if upload {
			a.Close()
		} else {
			d.Close()
			want = "download_eof"
		}
		select {
		case <-done:
		case <-time.After(time.Second):
			t.Fatal("relay stalled")
		}
		a.Close()
		d.Close()
		info.NoteRelayEnd(!upload, io.ErrClosedPipe)
		if got := info.FirstRelayEnd(); got != want {
			t.Fatalf("got %s want %s", got, want)
		}
	}
}
