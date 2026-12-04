package outboundgroup

import C "github.com/metacubex/mihomo/constant"

type smartMemberIndex struct {
	all    []C.Proxy
	byName map[string]C.Proxy
}

func (s *Smart) indexMembers(all []C.Proxy) *smartMemberIndex {
	if len(all) < maxSelected {
		return nil
	}
	matches := func(index *smartMemberIndex) bool {
		return index != nil && len(index.all) == len(all) && &index.all[0] == &all[0]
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
	index := &smartMemberIndex{all: all, byName: make(map[string]C.Proxy, len(all))}
	for _, p := range all {
		index.byName[p.Name()] = p
	}
	s.memberIndex.Store(index)
	return index
}
