package tenantmigration

import (
	"sort"
	"sync"
)

type tenantLockManager struct {
	mu    sync.Mutex
	locks map[string]*sync.Mutex
}

func newTenantLockManager() *tenantLockManager {
	return &tenantLockManager{locks: make(map[string]*sync.Mutex)}
}

// Lock acquires stable per-tenant mutexes in lexical order. Locking both
// endpoints prevents two migrations sharing a source or target from interleaving
// their commit-critical sections.
func (m *tenantLockManager) Lock(tenants ...string) func() {
	unique := make([]string, 0, len(tenants))
	seen := make(map[string]struct{}, len(tenants))
	for _, tenant := range tenants {
		if _, ok := seen[tenant]; ok {
			continue
		}
		seen[tenant] = struct{}{}
		unique = append(unique, tenant)
	}
	sort.Strings(unique)

	m.mu.Lock()
	mutexes := make([]*sync.Mutex, 0, len(unique))
	for _, tenant := range unique {
		mu := m.locks[tenant]
		if mu == nil {
			mu = &sync.Mutex{}
			m.locks[tenant] = mu
		}
		mutexes = append(mutexes, mu)
	}
	m.mu.Unlock()

	for _, mu := range mutexes {
		mu.Lock()
	}

	return func() {
		for i := len(mutexes) - 1; i >= 0; i-- {
			mutexes[i].Unlock()
		}
	}
}
