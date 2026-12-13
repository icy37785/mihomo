package smartexternal

import (
	"context"
	"fmt"
	"testing"
	"time"
)

func benchmarkEntries(now time.Time, size int, kind string) []Entry {
	entries := make([]Entry, 0, size)
	for i := 0; i < size; i++ {
		entries = append(entries, entryAt(now, .5, 0,
			fmt.Sprintf("entry-%04d", i), kind,
			fmt.Sprintf("exit-%02d", i%32),
			fmt.Sprintf("h%04d.example.com", i), "192.0.2.10"))
	}
	return entries
}

// 固定出口数量，用不同证据量检查是否退化为全表遍历。
func BenchmarkExternalSelectionByEvidenceCount(b *testing.B) {
	now := time.Date(2026, time.December, 12, 0, 0, 0, 0, time.UTC)
	for _, size := range []int{1, 128, 1024} {
		for _, scoped := range []bool{false, true} {
			format, kind := "legacy", ""
			var policy *RequestPolicy
			if scoped {
				format, kind, policy = "scoped", "known_bandwidth", testPolicy()
			}
			b.Run(fmt.Sprintf("%s/evidence=%d", format, size), func(b *testing.B) {
				s := NewStore()
				s.policyDisabled = false
				snapshot := applySnapshot(s, now, policy, benchmarkEntries(now, size, kind))
				if err := s.Replace(snapshot, now); err != nil {
					b.Fatal(err)
				}
				q := Scope{Identity: s.Identity(), SourceIP: "192.0.2.10", Host: "h0000.example.com", Network: "tcp", AddressFamily: "ipv4", Chains: []string{"smart", "app"}}
				b.ReportAllocs()
				b.ResetTimer()
				for i := 0; i < b.N; i++ {
					_ = s.Selection(context.Background(), q, now)
				}
			})
		}
	}
}
