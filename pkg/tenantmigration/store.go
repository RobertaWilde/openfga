package tenantmigration

import (
	"context"
	"sort"
	"sync"
)

// Backend is the tenant-scoped storage surface required by the migrator.
// Production adapters should bind Begin to one database transaction so all
// staged writes become visible only at Commit.
type Backend interface {
	ReadSnapshot(ctx context.Context, tenant string) (Snapshot, error)
	Begin(ctx context.Context) (Transaction, error)
}

// Transaction is an atomic migration unit. A failed migration must call
// Rollback; a successful migration calls Commit exactly once.
type Transaction interface {
	ReadSnapshot(ctx context.Context, tenant string) (Snapshot, error)
	PutModel(ctx context.Context, model Model) error
	PutTuples(ctx context.Context, tenant string, tuples []Tuple) error
	Commit(ctx context.Context) error
	Rollback(ctx context.Context) error
}

// SnapshotRestorer is implemented by backends that can undo a committed
// migration by replacing a tenant with its before-image.
type SnapshotRestorer interface {
	RestoreSnapshot(ctx context.Context, tenant string, snapshot Snapshot) error
}

type tenantState struct {
	models map[string]Model
	tuples map[string]Tuple
}

// MemoryStore is a concurrency-safe in-memory Backend used by tests and
// standalone migrations.
type MemoryStore struct {
	mu      sync.RWMutex
	tenants map[string]*tenantState
}

// NewMemoryStore creates an empty memory store.
func NewMemoryStore() *MemoryStore {
	return &MemoryStore{tenants: make(map[string]*tenantState)}
}

// SeedModel directly inserts a model. It is primarily intended for fixtures.
func (s *MemoryStore) SeedModel(model Model) {
	s.mu.Lock()
	defer s.mu.Unlock()
	state := s.ensureStateLocked(model.Tenant)
	state.models[model.ID] = model
}

// SeedTuple directly inserts a relationship tuple. It is primarily intended
// for fixtures.
func (s *MemoryStore) SeedTuple(tuple Tuple) {
	s.mu.Lock()
	defer s.mu.Unlock()
	state := s.ensureStateLocked(tuple.Tenant)
	state.tuples[tuple.Identity()] = tuple
}

// ReadSnapshot returns a deterministic deep copy of one tenant partition.
func (s *MemoryStore) ReadSnapshot(_ context.Context, tenant string) (Snapshot, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()

	state := s.tenants[tenant]
	if state == nil {
		return Snapshot{}, nil
	}

	snapshot := Snapshot{
		Models: make([]Model, 0, len(state.models)),
		Tuples: make([]Tuple, 0, len(state.tuples)),
	}
	for _, model := range state.models {
		snapshot.Models = append(snapshot.Models, model)
	}
	for _, tuple := range state.tuples {
		snapshot.Tuples = append(snapshot.Tuples, tuple)
	}

	sort.Slice(snapshot.Models, func(i, j int) bool {
		return snapshot.Models[i].ID < snapshot.Models[j].ID
	})
	sort.Slice(snapshot.Tuples, func(i, j int) bool {
		return snapshot.Tuples[i].Identity() < snapshot.Tuples[j].Identity()
	})
	return snapshot, nil
}

// Begin starts an in-memory transaction with private staged writes.
func (s *MemoryStore) Begin(_ context.Context) (Transaction, error) {
	return &memoryTransaction{
		store:  s,
		models: make(map[string]Model),
		tuples: make(map[string]Tuple),
	}, nil
}

// RestoreSnapshot atomically replaces one tenant partition.
func (s *MemoryStore) RestoreSnapshot(ctx context.Context, tenant string, snapshot Snapshot) error {
	if err := ctx.Err(); err != nil {
		return err
	}

	s.mu.Lock()
	defer s.mu.Unlock()

	state := &tenantState{
		models: make(map[string]Model, len(snapshot.Models)),
		tuples: make(map[string]Tuple, len(snapshot.Tuples)),
	}
	for _, model := range snapshot.Models {
		model.Tenant = tenant
		state.models[model.ID] = model
	}
	for _, tuple := range snapshot.Tuples {
		tuple.Tenant = tenant
		state.tuples[tuple.Identity()] = tuple
	}
	s.tenants[tenant] = state
	return nil
}

func (s *MemoryStore) ensureStateLocked(tenant string) *tenantState {
	state := s.tenants[tenant]
	if state == nil {
		state = &tenantState{
			models: make(map[string]Model),
			tuples: make(map[string]Tuple),
		}
		s.tenants[tenant] = state
	}
	return state
}

type memoryTransaction struct {
	store  *MemoryStore
	models map[string]Model
	tuples map[string]Tuple
	closed bool
}

func (tx *memoryTransaction) ReadSnapshot(ctx context.Context, tenant string) (Snapshot, error) {
	return tx.store.ReadSnapshot(ctx, tenant)
}

func (tx *memoryTransaction) PutModel(_ context.Context, model Model) error {
	if err := model.Validate(); err != nil {
		return err
	}
	tx.models[model.Key()] = model
	return nil
}

func (tx *memoryTransaction) PutTuples(_ context.Context, tenant string, tuples []Tuple) error {
	for _, tuple := range tuples {
		if tuple.Tenant != tenant {
			return ErrInvalidRequest
		}
		if err := tuple.Validate(); err != nil {
			return err
		}
		tx.tuples[tuple.Key()] = tuple
	}
	return nil
}

func (tx *memoryTransaction) Commit(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if tx.closed {
		return ErrMigrationFailed
	}

	tx.store.mu.Lock()
	defer tx.store.mu.Unlock()

	for _, model := range tx.models {
		state := tx.store.ensureStateLocked(model.Tenant)
		state.models[model.ID] = model
	}
	for _, tuple := range tx.tuples {
		state := tx.store.ensureStateLocked(tuple.Tenant)
		state.tuples[tuple.Identity()] = tuple
	}
	tx.closed = true
	return nil
}

func (tx *memoryTransaction) Rollback(_ context.Context) error {
	tx.closed = true
	tx.models = make(map[string]Model)
	tx.tuples = make(map[string]Tuple)
	return nil
}
