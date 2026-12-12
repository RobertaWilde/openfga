package tenantmigration

import "sync"

// Journal retains before-images and committed results for explicit rollback.
type Journal struct {
	mu      sync.RWMutex
	entries map[string]JournalEntry
	order   []string
}

// NewJournal creates an empty migration journal.
func NewJournal() *Journal {
	return &Journal{entries: make(map[string]JournalEntry)}
}

// Record stores a committed migration entry.
func (j *Journal) Record(entry JournalEntry) {
	j.mu.Lock()
	defer j.mu.Unlock()
	if _, exists := j.entries[entry.Result.MigrationID]; !exists {
		j.order = append(j.order, entry.Result.MigrationID)
	}
	j.entries[entry.Result.MigrationID] = entry
}

// Get returns one journal entry.
func (j *Journal) Get(migrationID string) (JournalEntry, bool) {
	j.mu.RLock()
	defer j.mu.RUnlock()
	entry, ok := j.entries[migrationID]
	return entry, ok
}

// MarkRolledBack records that a committed migration was undone.
func (j *Journal) MarkRolledBack(migrationID string) {
	j.mu.Lock()
	defer j.mu.Unlock()
	if entry, ok := j.entries[migrationID]; ok {
		entry.RolledBack = true
		j.entries[migrationID] = entry
	}
}

// List returns all journal entries in commit order.
func (j *Journal) List() []JournalEntry {
	j.mu.RLock()
	defer j.mu.RUnlock()
	entries := make([]JournalEntry, 0, len(j.order))
	for _, id := range j.order {
		entries = append(entries, j.entries[id])
	}
	return entries
}
