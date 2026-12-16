package smartexternal

import (
	"errors"
	"fmt"
	"os"
	"strings"

	C "github.com/metacubex/mihomo/constant"
)

type Policy struct {
	Applied  bool   `json:"applied"`
	Revision uint64 `json:"snapshot_revision"`
}

func (s *Store) Policy() Policy {
	s.mu.Lock()
	defer s.mu.Unlock()
	return Policy{Applied: !s.policyDisabled, Revision: s.snapshot.Revision}
}

// LocalClash owns the durable preference. Snapshot publishers never write it.
func (s *Store) ReloadPolicy() (Policy, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	raw, err := os.ReadFile(C.Path.Resolve("smart-external-rewards-applied.json"))
	enabled := false
	switch {
	case errors.Is(err, os.ErrNotExist):
		err = nil
	case err != nil:
	case strings.TrimSpace(string(raw)) == "true":
		enabled = true
	case strings.TrimSpace(string(raw)) != "false":
		err = fmt.Errorf("external reward policy must be a JSON boolean")
	}
	if !enabled {
		s.resetFeedback()
		s.udpHistory = nil
	}
	s.policyDisabled = !enabled
	return Policy{Applied: enabled, Revision: s.snapshot.Revision}, err
}
