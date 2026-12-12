package tenantmigration

import (
	"context"
	"errors"
	"reflect"
	"sync/atomic"
	"testing"
	"time"
)

var testEpoch = time.Date(2026, time.December, 12, 1, 0, 0, 0, time.UTC)

func testModel(tenant, id, definition string, createdAt time.Time) Model {
	return Model{
		Tenant:        tenant,
		ID:            id,
		SchemaVersion: "1.1",
		Definition:    definition,
		CreatedAt:     createdAt,
	}
}

func testTuple(tenant, object, relation, user string) Tuple {
	return Tuple{Tenant: tenant, Object: object, Relation: relation, User: user}
}

func seedMigrationFixture(t *testing.T, store *MemoryStore, source, target string) {
	t.Helper()
	store.SeedModel(testModel(source, "model-source", "model\n\tschema 1.1\ntype user\n\ntype document\n\trelations\n\t\tdefine viewer: [user]\n", testEpoch))
	store.SeedTuple(testTuple(source, "document:1", "viewer", "user:alice"))
	store.SeedTuple(testTuple(source, "document:1", "editor", "user:bob"))
	store.SeedTuple(testTuple(source, "folder:2", "viewer", "group:eng#member"))
	store.SeedModel(testModel(target, "model-target-existing", "model\n\tschema 1.1\ntype user\n", testEpoch.Add(-time.Hour)))
	store.SeedTuple(testTuple(target, "document:existing", "viewer", "user:carol"))
}

func tupleIdentitySet(snapshot Snapshot) map[string]Tuple {
	result := make(map[string]Tuple, len(snapshot.Tuples))
	for _, tuple := range snapshot.Tuples {
		result[tuple.Identity()] = tuple
	}
	return result
}

func TestModelOnlyMigrationPreservesTenantIsolation(t *testing.T) {
	ctx := context.Background()
	store := NewMemoryStore()
	migrator := NewMigrator(store)
	source := "tenant-a"
	target := "tenant-b"
	seedMigrationFixture(t, store, source, target)

	result, err := migrator.Migrate(ctx, Request{
		SourceTenant: source,
		TargetTenant: target,
	})
	if err != nil {
		t.Fatalf("Migrate model-only returned error: %v", err)
	}
	if result.Mode != ModeModelOnly {
		t.Fatalf("mode = %q, want %q", result.Mode, ModeModelOnly)
	}
	if result.ModelsCopied != 1 || result.TuplesCopied != 0 {
		t.Fatalf("copied counts = models:%d tuples:%d, want 1/0", result.ModelsCopied, result.TuplesCopied)
	}
	if result.Duration >= DefaultMigrationTimeout {
		t.Fatalf("migration duration %s exceeds %s", result.Duration, DefaultMigrationTimeout)
	}

	targetSnapshot, err := store.ReadSnapshot(ctx, target)
	if err != nil {
		t.Fatalf("ReadSnapshot target: %v", err)
	}
	if violations := CheckIsolation(target, targetSnapshot); len(violations) != 0 {
		t.Fatalf("target isolation violations: %v", violations)
	}
	if len(targetSnapshot.Models) != 2 {
		t.Fatalf("target models = %d, want source model plus existing target model", len(targetSnapshot.Models))
	}
	if len(targetSnapshot.Tuples) != 1 {
		t.Fatalf("model-only migration copied %d tuples, want only the pre-existing target tuple", len(targetSnapshot.Tuples))
	}

	authorizer := NewDirectAuthorizer(store)
	sourceAllowed, err := authorizer.Allow(ctx, source, Check{Object: "document:1", Relation: "viewer", User: "user:alice"})
	if err != nil {
		t.Fatalf("source Allow: %v", err)
	}
	if !sourceAllowed {
		t.Fatal("source tenant lost its original relationship after migration")
	}
	targetAllowed, err := authorizer.Allow(ctx, target, Check{Object: "document:1", Relation: "viewer", User: "user:alice"})
	if err != nil {
		t.Fatalf("target Allow: %v", err)
	}
	if targetAllowed {
		t.Fatal("model-only migration copied A tenant relationship into B tenant")
	}

	sourceSnapshot, err := store.ReadSnapshot(ctx, source)
	if err != nil {
		t.Fatalf("ReadSnapshot source: %v", err)
	}
	if len(sourceSnapshot.Tuples) != 3 {
		t.Fatalf("source tuples = %d, want 3 unchanged", len(sourceSnapshot.Tuples))
	}
}

func TestCopyRelationshipsMigrationScopesRecordsToTarget(t *testing.T) {
	ctx := context.Background()
	store := NewMemoryStore()
	migrator := NewMigrator(store)
	source := "tenant-a"
	target := "tenant-b"
	seedMigrationFixture(t, store, source, target)

	result, err := migrator.Migrate(ctx, Request{
		SourceTenant: source,
		TargetTenant: target,
		Mode:         ModeCopyRelationships,
	})
	if err != nil {
		t.Fatalf("Migrate copy relationships returned error: %v", err)
	}
	if result.TuplesCopied != 3 {
		t.Fatalf("TuplesCopied = %d, want 3", result.TuplesCopied)
	}

	targetSnapshot, err := store.ReadSnapshot(ctx, target)
	if err != nil {
		t.Fatalf("ReadSnapshot target: %v", err)
	}
	if violations := CheckIsolation(target, targetSnapshot); len(violations) != 0 {
		t.Fatalf("target isolation violations: %v", violations)
	}

	targetTuples := tupleIdentitySet(targetSnapshot)
	expected := []Tuple{
		testTuple(target, "document:1", "viewer", "user:alice"),
		testTuple(target, "document:1", "editor", "user:bob"),
		testTuple(target, "folder:2", "viewer", "group:eng#member"),
		testTuple(target, "document:existing", "viewer", "user:carol"),
	}
	for _, expectedTuple := range expected {
		actual, ok := targetTuples[expectedTuple.Identity()]
		if !ok {
			t.Fatalf("expected tuple %q missing from target", expectedTuple.Identity())
		}
		if actual.Tenant != target {
			t.Fatalf("copied tuple tenant = %q, want %q", actual.Tenant, target)
		}
	}

	authorizer := NewDirectAuthorizer(store)
	checks := []Check{
		{Object: "document:1", Relation: "viewer", User: "user:alice"},
		{Object: "document:1", Relation: "editor", User: "user:bob"},
		{Object: "folder:2", Relation: "viewer", User: "group:eng#member"},
		{Object: "document:existing", Relation: "viewer", User: "user:carol"},
	}
	for _, check := range checks {
		allowed, err := authorizer.Allow(ctx, target, check)
		if err != nil {
			t.Fatalf("Allow(%+v): %v", check, err)
		}
		if !allowed {
			t.Fatalf("migrated relationship denied in target: %+v", check)
		}
	}

	denied, err := authorizer.Allow(ctx, target, Check{Object: "document:1", Relation: "viewer", User: "user:mallory"})
	if err != nil {
		t.Fatalf("unrelated Allow: %v", err)
	}
	if denied {
		t.Fatal("unrelated user gained access in target tenant")
	}
}

func TestMigrateRejectsInvalidRequests(t *testing.T) {
	migrator := NewMigrator(NewMemoryStore())
	tests := []struct {
		name    string
		request Request
	}{
		{name: "empty source", request: Request{SourceTenant: " ", TargetTenant: "b"}},
		{name: "empty target", request: Request{SourceTenant: "a", TargetTenant: ""}},
		{name: "same tenant", request: Request{SourceTenant: "a", TargetTenant: "a", Mode: ModeCopyRelationships}},
		{name: "unknown mode", request: Request{SourceTenant: "a", TargetTenant: "b", Mode: Mode("snapshot_everything")}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			_, err := migrator.Migrate(context.Background(), tt.request)
			if !errors.Is(err, ErrInvalidRequest) {
				t.Fatalf("error = %v, want wrapped ErrInvalidRequest", err)
			}
		})
	}
}

func TestMigrateMissingModel(t *testing.T) {
	store := NewMemoryStore()
	migrator := NewMigrator(store)
	store.SeedTuple(testTuple("source-a", "document:1", "viewer", "user:alice"))

	_, err := migrator.Migrate(context.Background(), Request{
		SourceTenant: "source-a",
		TargetTenant: "target-b",
		Mode:         ModeCopyRelationships,
	})
	if !errors.Is(err, ErrModelNotFound) {
		t.Fatalf("error = %v, want ErrModelNotFound", err)
	}
}

type failingBackend struct {
	base          *MemoryStore
	failPutTuples atomic.Bool
	failCommit    atomic.Bool
}

func (b *failingBackend) ReadSnapshot(ctx context.Context, tenant string) (Snapshot, error) {
	return b.base.ReadSnapshot(ctx, tenant)
}

func (b *failingBackend) Begin(ctx context.Context) (Transaction, error) {
	tx, err := b.base.Begin(ctx)
	if err != nil {
		return nil, err
	}
	return &failingTransaction{Transaction: tx, backend: b}, nil
}

type failingTransaction struct {
	Transaction
	backend *failingBackend
}

func (tx *failingTransaction) PutTuples(ctx context.Context, tenant string, tuples []Tuple) error {
	if tx.backend.failPutTuples.Load() {
		return errors.New("injected tuple staging failure")
	}
	return tx.Transaction.PutTuples(ctx, tenant, tuples)
}

func (tx *failingTransaction) Commit(ctx context.Context) error {
	if tx.backend.failCommit.Load() {
		return errors.New("injected commit failure")
	}
	return tx.Transaction.Commit(ctx)
}

func TestFailedStagingRollsBackTarget(t *testing.T) {
	ctx := context.Background()
	store := NewMemoryStore()
	backend := &failingBackend{base: store}
	backend.failPutTuples.Store(true)
	migrator := NewMigrator(backend)
	seedMigrationFixture(t, store, "tenant-a", "tenant-b")

	_, err := migrator.Migrate(ctx, Request{
		SourceTenant: "tenant-a",
		TargetTenant: "tenant-b",
		Mode:         ModeCopyRelationships,
	})
	if !errors.Is(err, ErrMigrationFailed) {
		t.Fatalf("error = %v, want ErrMigrationFailed", err)
	}

	targetSnapshot, err := store.ReadSnapshot(ctx, "tenant-b")
	if err != nil {
		t.Fatalf("ReadSnapshot target: %v", err)
	}
	if len(targetSnapshot.Models) != 1 || targetSnapshot.Models[0].ID != "model-target-existing" {
		t.Fatalf("target models after failed staging = %+v", targetSnapshot.Models)
	}
	if len(targetSnapshot.Tuples) != 1 || targetSnapshot.Tuples[0].Identity() != "document:existing\x00viewer\x00user:carol" {
		t.Fatalf("target tuples after failed staging = %+v", targetSnapshot.Tuples)
	}
	if entries := migrator.Journal().List(); len(entries) != 0 {
		t.Fatalf("failed migration wrote %d journal entries", len(entries))
	}
}

func TestFailedCommitRollsBackTarget(t *testing.T) {
	ctx := context.Background()
	store := NewMemoryStore()
	backend := &failingBackend{base: store}
	backend.failCommit.Store(true)
	migrator := NewMigrator(backend)
	seedMigrationFixture(t, store, "tenant-a", "tenant-b")

	_, err := migrator.Migrate(ctx, Request{
		SourceTenant: "tenant-a",
		TargetTenant: "tenant-b",
		Mode:         ModeCopyRelationships,
	})
	if !errors.Is(err, ErrMigrationFailed) {
		t.Fatalf("error = %v, want ErrMigrationFailed", err)
	}

	targetSnapshot, err := store.ReadSnapshot(ctx, "tenant-b")
	if err != nil {
		t.Fatalf("ReadSnapshot target: %v", err)
	}
	if len(targetSnapshot.Tuples) != 1 {
		t.Fatalf("commit failure exposed %d target tuples, want original 1", len(targetSnapshot.Tuples))
	}
	for _, tuple := range targetSnapshot.Tuples {
		if tuple.Object != "document:existing" {
			t.Fatalf("foreign or staged tuple survived commit failure: %+v", tuple)
		}
	}
}

func TestExplicitRollbackRestoresBeforeImage(t *testing.T) {
	ctx := context.Background()
	store := NewMemoryStore()
	migrator := NewMigrator(store)
	source := "tenant-a"
	target := "tenant-b"
	seedMigrationFixture(t, store, source, target)

	before, err := store.ReadSnapshot(ctx, target)
	if err != nil {
		t.Fatalf("ReadSnapshot before: %v", err)
	}
	result, err := migrator.Migrate(ctx, Request{
		SourceTenant:   source,
		TargetTenant:   target,
		Mode:           ModeCopyRelationships,
		IdempotencyKey: "rollback-case",
	})
	if err != nil {
		t.Fatalf("Migrate: %v", err)
	}

	if err := migrator.RollbackMigration(ctx, result.MigrationID); err != nil {
		t.Fatalf("RollbackMigration: %v", err)
	}
	restored, err := store.ReadSnapshot(ctx, target)
	if err != nil {
		t.Fatalf("ReadSnapshot after rollback: %v", err)
	}
	if !reflect.DeepEqual(before, restored) {
		t.Fatalf("rollback did not restore before-image\nbefore: %+v\nafter:  %+v", before, restored)
	}

	authorizer := NewDirectAuthorizer(store)
	allowed, err := authorizer.Allow(ctx, target, Check{Object: "document:1", Relation: "viewer", User: "user:alice"})
	if err != nil {
		t.Fatalf("Allow after rollback: %v", err)
	}
	if allowed {
		t.Fatal("copied relationship remains authorized after rollback")
	}

	entry, ok := migrator.Journal().Get(result.MigrationID)
	if !ok || !entry.RolledBack {
		t.Fatalf("journal entry not marked rolled back: ok=%v entry=%+v", ok, entry)
	}
	if err := migrator.RollbackMigration(ctx, "missing-migration"); !errors.Is(err, ErrRollbackNotFound) {
		t.Fatalf("unknown rollback error = %v, want ErrRollbackNotFound", err)
	}

	remigrated, err := migrator.Migrate(ctx, Request{
		SourceTenant:   source,
		TargetTenant:   target,
		Mode:           ModeCopyRelationships,
		IdempotencyKey: "rollback-case",
	})
	if err != nil {
		t.Fatalf("re-migrate after rollback: %v", err)
	}
	if remigrated.MigrationID == result.MigrationID {
		t.Fatal("idempotency cache was not invalidated by rollback")
	}
}

func TestIdempotentConcurrentKeyReturnsCommittedResult(t *testing.T) {
	ctx := context.Background()
	store := NewMemoryStore()
	migrator := NewMigrator(store)
	seedMigrationFixture(t, store, "tenant-a", "tenant-b")

	request := Request{
		SourceTenant:   "tenant-a",
		TargetTenant:   "tenant-b",
		Mode:           ModeCopyRelationships,
		IdempotencyKey: "same-migration-key",
	}
	first, err := migrator.Migrate(ctx, request)
	if err != nil {
		t.Fatalf("first Migrate: %v", err)
	}
	second, err := migrator.Migrate(ctx, request)
	if err != nil {
		t.Fatalf("second Migrate: %v", err)
	}
	if first.MigrationID != second.MigrationID || first.Duration != second.Duration {
		t.Fatalf("idempotent results differ: %+v vs %+v", first, second)
	}
	targetSnapshot, err := store.ReadSnapshot(ctx, "tenant-b")
	if err != nil {
		t.Fatalf("ReadSnapshot: %v", err)
	}
	if len(targetSnapshot.Tuples) != 4 {
		t.Fatalf("idempotent migration produced %d tuples, want 4", len(targetSnapshot.Tuples))
	}
}

func TestResultDurationIsMeasured(t *testing.T) {
	store := NewMemoryStore()
	clock := &fakeClock{now: testEpoch}
	migrator := NewMigrator(store, WithClock(clock.nowFunc()))
	store.SeedModel(testModel("a", "m", "model", testEpoch))

	result, err := migrator.Migrate(context.Background(), Request{SourceTenant: "a", TargetTenant: "b"})
	if err != nil {
		t.Fatalf("Migrate: %v", err)
	}
	if result.Duration != 0 {
		t.Fatalf("duration with fixed clock = %s, want 0", result.Duration)
	}
	if result.StartedAt != testEpoch || result.CompletedAt != testEpoch {
		t.Fatalf("timestamps = %s/%s, want %s", result.StartedAt, result.CompletedAt, testEpoch)
	}
}

type fakeClock struct {
	now time.Time
}

func (c *fakeClock) nowFunc() func() time.Time {
	return func() time.Time { return c.now }
}
