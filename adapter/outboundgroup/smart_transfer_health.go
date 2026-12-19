package outboundgroup

import "time"

const (
	downloadEvidenceAge   = 15 * time.Minute
	downloadAvoidTime     = 5 * time.Minute
	downloadTrialInterval = 30 * time.Second
)

type downloadSample struct {
	at         time.Time
	resetBytes int64
}

// Protected by smartDialHealth.mu. Keep large transfers separate from the
// service's short responses. A reset is evidence, not proof of truncation.
type downloadHealth struct {
	recent                  [7]downloadSample
	next                    int
	lastReset, until, trial time.Time
	request                 string
	proofBytes              int64
	level                   int
	witness                 string
	witnessAt               time.Time
}

func (q *downloadHealth) probation(now time.Time) bool {
	return q != nil && !q.until.IsZero() && now.Before(q.until.Add(10*time.Minute))
}

func (q *downloadHealth) observe(d *smartDelivery, now time.Time) string {
	if d.started.Before(q.lastReset) || d.started.Before(q.until) || d.RequestID != "" && d.RequestID == q.request {
		return ""
	}
	if !q.lastReset.IsZero() && !q.probation(now) && now.Sub(q.lastReset) >= downloadEvidenceAge {
		q.request = ""
		q.lastReset, q.trial = time.Time{}, time.Time{}
	}
	if d.Outcome == "response" {
		if q.probation(now) && d.Downloaded >= q.proofBytes {
			*q = downloadHealth{}
			return "download_recovered"
		}
		q.push(now, 0)
		return ""
	}
	count, failures := 0, 0
	similar := false
	for _, sample := range q.recent {
		if sample.at.IsZero() || now.Sub(sample.at) >= downloadEvidenceAge {
			continue
		}
		count++
		if sample.resetBytes == 0 {
			continue
		}
		failures++
		delta := sample.resetBytes - d.Downloaded
		if delta < 0 {
			delta = -delta
		}
		if sample.resetBytes >= 1<<20 && d.Downloaded >= 1<<20 && delta <= sample.resetBytes/20 {
			similar = true
		}
	}
	retry := q.probation(now)
	q.push(now, d.Downloaded)
	q.lastReset, q.request = now, d.RequestID
	if !retry && !similar && (failures+1 < 3 || (failures+1)*2 < count+1) {
		return ""
	}
	q.cool(d.Downloaded, now)
	if similar {
		return "download_size_avoid"
	}
	return "download_reset_avoid"
}

func (q *downloadHealth) push(now time.Time, size int64) {
	q.recent[q.next] = downloadSample{at: now, resetBytes: size}
	q.next = (q.next + 1) % len(q.recent)
}

func (q *downloadHealth) cool(size int64, now time.Time) {
	if now.Sub(q.until) > time.Hour {
		q.level = 0
		q.proofBytes = 0
	}
	durations := [...]time.Duration{downloadAvoidTime, 15 * time.Minute, 30 * time.Minute}
	if q.level < len(durations) {
		q.level++
	}
	q.lastReset = now
	q.until = now.Add(durations[q.level-1])
	if proof := size - size/20; proof > q.proofBytes {
		q.proofBytes = proof
	}
}

func downloadAvoided(action string) bool {
	return action == "download_size_avoid" || action == "download_reset_avoid" || action == "download_route_avoid"
}

// Corroborate independent service verdicts, never a count of parallel sockets.
func (q *downloadHealth) routeResult(d *smartDelivery, action string, now time.Time) string {
	if q.probation(now) {
		if d.started.Before(q.until) {
			return action
		}
		if d.Outcome == "response" {
			if d.Downloaded >= q.proofBytes {
				*q = downloadHealth{}
				return "download_route_recovered"
			}
		} else {
			q.cool(d.Downloaded, now)
			return "download_route_avoid"
		}
	} else if downloadAvoided(action) {
		if q.witness != "" && q.witness != d.business && now.Sub(q.witnessAt) <= 30*time.Minute {
			q.cool(d.Downloaded, now)
			action = "download_route_avoid"
		}
		q.witness, q.witnessAt = d.business, now
	}
	return action
}
