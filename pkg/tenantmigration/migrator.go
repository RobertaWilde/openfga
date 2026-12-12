package tenantmigration

import (
	"context"
	"fmt"
	"sync"
	"time"
)

// Migrator coordinates tenant-scoped authorization model migrations.
//
// A Migrator is safe for concurrent use. Each migration acquires stable
// locks for both tenant endpoints, stages all writes in one Backend
// transaction, verifies the committed partition, and records a before-image
// for explicit rollback.
type Migrator struct {
	backend        Backend
	locks          *tenantLockManager
	journal        *Journal
	defaultTimeout time.Duration
	now            func() time.Time

	idempotencyMu sync.Mutex
	idempotent    map[string]Result
}

// MigratorOption configures a Migrator.
type MigratorOption func(*Migrator)

// WithJournal supplies a custom migration journal.
func WithJournal(journal *Journal) MigratorOption {
	return func(m *Migrator) {
		m.journal = journal
	}
}

// WithDefaultTimeout overrides the one-second migration budget.
func WithDefaultTimeout(timeout time.Duration) MigratorOption {
	return func(m *Migrator) {
		m.defaultTimeout = timeout
	}
}

// WithClock overrides the clock used for latency measurements.
func WithClock(now func() time.Time) MigratorOption {
	return func(m *Migrator) {
		if now != nil {
			m.now = now
		}
	}
}

// NewMigrator creates a migration coordinator.
func NewMigrator(backend Backend, options ...MigratorOption) *Migrator {
	migrator := &Migrator{
		backend:        backend,
		locks:          newTenantLockManager(),
		journal:        NewJournal(),
		defaultTimeout: DefaultMigrationTimeout,
		now:            time.Now,
		idempotent:     make(map[string]Result),
	}
	for _, option := range options {
		option(migrator)
	}
	if migrator.journal == nil {
		migrator.journal = NewJournal()
	}
	if migrator.defaultTimeout <= 0 {
		migrator.defaultTimeout = DefaultMigrationTimeout
	}
	return migrator
}

// Journal returns the migration journal.
func (m *Migrator) Journal() *Journal {
	return m.journal
}

// Migrate runs one tenant migration.
//
// The default ModeModelOnly copies only the latest authorization model. Use
// ModeCopyRelationships only for an explicitly approved data migration; every
// copied tuple is rewritten to the target tenant partition and validated
// before commit.
func (m *Migrator) Migrate(ctx context.Context, request Request) (Result, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	request, err := normalizeRequest(request, m.defaultTimeout)
	if err != nil {
		return Result{}, err
	}

	if request.IdempotencyKey != "" {
		if cached, ok := m.cachedResult(request.IdempotencyKey); ok {
			return cached, nil
		}
	}

	unlock := m.locks.Lock(request.SourceTenant, request.TargetTenant)
	defer unlock()

	if request.IdempotencyKey != "" {
		if cached, ok := m.cachedResult(request.IdempotencyKey); ok {
			return cached, nil
		}
	}

	migrationCtx := ctx
	var cancel context.CancelFunc
	if request.Timeout > 0 {
		migrationCtx, cancel = context.WithTimeout(ctx, request.Timeout)
		defer cancel()
	}

	startedAt := m.now()
	result := Result{
		MigrationID:    request.MigrationID,
		IdempotencyKey: request.IdempotencyKey,
		SourceTenant:   request.SourceTenant,
		TargetTenant:   request.TargetTenant,
		Mode:           request.Mode,
		Status:         "committed",
		StartedAt:      startedAt,
	}
	if result.MigrationID == "" {
		result.MigrationID = newMigrationID()
	}

	tx, err := m.backend.Begin(migrationCtx)
	if err != nil {
		return result, fmt.Errorf("%w: begin transaction: %w", ErrMigrationFailed, err)
	}

	committed := false
	defer func() {
		if !committed {
			_ = tx.Rollback(context.Background())
		}
	}()

	sourceSnapshot, err := tx.ReadSnapshot(migrationCtx, request.SourceTenant)
	if err != nil {
		return result, fmt.Errorf("%w: read source tenant %q: %w", ErrMigrationFailed, request.SourceTenant, err)
	}
	targetBefore, err := tx.ReadSnapshot(migrationCtx, request.TargetTenant)
	if err != nil {
		return result, fmt.Errorf("%w: read target tenant %q: %w", ErrMigrationFailed, request.TargetTenant, err)
	}

	model, ok := latestModel(sourceSnapshot.Models)
	if !ok {
		return result, fmt.Errorf("%w: tenant %q", ErrModelNotFound, request.SourceTenant)
	}
	if err := model.Validate(); err != nil {
		return result, err
	}

	copiedModel := model
	copiedModel.Tenant = request.TargetTenant
	if err := tx.PutModel(migrationCtx, copiedModel); err != nil {
		return result, fmt.Errorf("%w: stage model: %w", ErrMigrationFailed, err)
	}

	var copiedTuples []Tuple
	if request.Mode == ModeCopyRelationships {
		copiedTuples = make([]Tuple, 0, len(sourceSnapshot.Tuples))
		for _, tuple := range sourceSnapshot.Tuples {
			if tuple.Tenant != request.SourceTenant {
				return result, fmt.Errorf("%w: source read returned tuple in tenant %q while reading %q",
					ErrMigrationFailed, tuple.Tenant, request.SourceTenant)
			}
			if err := tuple.Validate(); err != nil {
				return result, err
			}
			tuple.Tenant = request.TargetTenant
			copiedTuples = append(copiedTuples, tuple)
		}
		if len(copiedTuples) > 0 {
			if err := tx.PutTuples(migrationCtx, request.TargetTenant, copiedTuples); err != nil {
				return result, fmt.Errorf("%w: stage relationships: %w", ErrMigrationFailed, err)
			}
		}
	}

	if err := tx.Commit(migrationCtx); err != nil {
		return result, fmt.Errorf("%w: commit target %q: %w", ErrMigrationFailed, request.TargetTenant, err)
	}
	committed = true

	afterCommit, err := m.backend.ReadSnapshot(migrationCtx, request.TargetTenant)
	if err != nil {
		return result, fmt.Errorf("%w: verify committed target: %w", ErrMigrationFailed, err)
	}
	if err := verifyCommittedMigration(request, copiedModel, copiedTuples, afterCommit); err != nil {
		if restorer, ok := m.backend.(SnapshotRestorer); ok {
			_ = restorer.RestoreSnapshot(context.Background(), request.TargetTenant, targetBefore.Clone())
		}
		return result, err
	}

	result.ModelID = copiedModel.ID
	result.ModelsCopied = 1
	result.TuplesCopied = len(copiedTuples)
	result.CompletedAt = m.now()
	result.Duration = result.CompletedAt.Sub(result.StartedAt)

	m.journal.Record(JournalEntry{
		Result:       result,
		BeforeTarget: targetBefore.Clone(),
	})
	if request.IdempotencyKey != "" {
		m.storeResult(request.IdempotencyKey, result)
	}
	return result, nil
}

// RollbackMigration restores the target tenant to its before-migration image.
func (m *Migrator) RollbackMigration(ctx context.Context, migrationID string) error {
	entry, ok := m.journal.Get(migrationID)
	if !ok {
		return fmt.Errorf("%w: %q", ErrRollbackNotFound, migrationID)
	}
	restorer, ok := m.backend.(SnapshotRestorer)
	if !ok {
		return fmt.Errorf("%w: %T", ErrRollbackUnsupported, m.backend)
	}
	if err := restorer.RestoreSnapshot(ctx, entry.Result.TargetTenant, entry.BeforeTarget.Clone()); err != nil {
		return fmt.Errorf("rollback migration %s: %w", migrationID, err)
	}
	m.journal.MarkRolledBack(migrationID)
	if entry.Result.IdempotencyKey != "" {
		m.deleteCachedResult(entry.Result.IdempotencyKey)
	}
	return nil
}

func (m *Migrator) cachedResult(key string) (Result, bool) {
	m.idempotencyMu.Lock()
	defer m.idempotencyMu.Unlock()
	result, ok := m.idempotent[key]
	return result, ok
}

func (m *Migrator) storeResult(key string, result Result) {
	m.idempotencyMu.Lock()
	defer m.idempotencyMu.Unlock()
	m.idempotent[key] = result
}

func (m *Migrator) deleteCachedResult(key string) {
	m.idempotencyMu.Lock()
	defer m.idempotencyMu.Unlock()
	delete(m.idempotent, key)
}

func verifyCommittedMigration(request Request, copiedModel Model, copiedTuples []Tuple, after Snapshot) error {
	if violations := CheckIsolation(request.TargetTenant, after); len(violations) > 0 {
		return fmt.Errorf("%w: %s", ErrMigrationFailed, violations[0].Error())
	}

	modelFound := false
	for _, model := range after.Models {
		if model.Tenant == request.TargetTenant &&
			model.ID == copiedModel.ID &&
			model.Definition == copiedModel.Definition {
			modelFound = true
			break
		}
	}
	if !modelFound {
		return fmt.Errorf("%w: copied model %q is absent from target %q",
			ErrMigrationFailed, copiedModel.ID, request.TargetTenant)
	}

	for _, expected := range copiedTuples {
		found := false
		for _, actual := range after.Tuples {
			if actual.Tenant == request.TargetTenant && actual.Identity() == expected.Identity() {
				found = true
				break
			}
		}
		if !found {
			return fmt.Errorf("%w: copied tuple %q is absent from target %q",
				ErrMigrationFailed, expected.Identity(), request.TargetTenant)
		}
	}
	return nil
}
