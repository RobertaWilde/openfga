package tenantmigration

import (
	"context"
	"fmt"
	"strings"
	"sync"
	"testing"
	"time"
)

func TestConcurrentDisjointMigrationsDoNotCross(t *testing.T) {
	ctx := context.Background()
	store := NewMemoryStore()
	migrator := NewMigrator(store)
	const pairs = 24
	const callersPerPair = 4

	for i := 0; i < pairs; i++ {
		source := fmt.Sprintf("source-%02d", i)
		store.SeedModel(testModel(source, fmt.Sprintf("model-%02d", i), "model", testEpoch.Add(time.Duration(i)*time.Second)))
		store.SeedTuple(testTuple(source, fmt.Sprintf("document:secret-%02d", i), "viewer", fmt.Sprintf("user:alice-%02d", i)))
		store.SeedTuple(testTuple(source, fmt.Sprintf("document:shared-%02d", i), "viewer", "user:public"))
	}

	var wg sync.WaitGroup
	errCh := make(chan error, pairs*callersPerPair)
	for i := 0; i < pairs; i++ {
		for caller := 0; caller < callersPerPair; caller++ {
			wg.Add(1)
			go func(index, callerIndex int) {
				defer wg.Done()
				_, err := migrator.Migrate(ctx, Request{
					SourceTenant:   fmt.Sprintf("source-%02d", index),
					TargetTenant:   fmt.Sprintf("target-%02d", index),
					Mode:           ModeCopyRelationships,
					IdempotencyKey: fmt.Sprintf("pair-%02d", index),
				})
				if err != nil {
					errCh <- fmt.Errorf("pair %02d caller %d: %w", index, callerIndex, err)
				}
			}(i, caller)
		}
	}
	wg.Wait()
	close(errCh)
	for err := range errCh {
		t.Fatal(err)
	}

	authorizer := NewDirectAuthorizer(store)
	for i := 0; i < pairs; i++ {
		source := fmt.Sprintf("source-%02d", i)
		target := fmt.Sprintf("target-%02d", i)
		snapshot, err := store.ReadSnapshot(ctx, target)
		if err != nil {
			t.Fatalf("ReadSnapshot %s: %v", target, err)
		}
		if violations := CheckIsolation(target, snapshot); len(violations) != 0 {
			t.Fatalf("%s violations: %v", target, violations)
		}
		if len(snapshot.Tuples) != 2 {
			t.Fatalf("%s tuple count = %d, want 2 (concurrent idempotent calls duplicated writes)", target, len(snapshot.Tuples))
		}

		allowed, err := authorizer.Allow(ctx, target, Check{
			Object:   fmt.Sprintf("document:secret-%02d", i),
			Relation: "viewer",
			User:     fmt.Sprintf("user:alice-%02d", i),
		})
		if err != nil {
			t.Fatalf("Allow own pair %02d: %v", i, err)
		}
		if !allowed {
			t.Fatalf("target %02d lost its own migrated relationship", i)
		}

		for j := 0; j < pairs; j++ {
			if j == i {
				continue
			}
			crossAllowed, err := authorizer.Allow(ctx, target, Check{
				Object:   fmt.Sprintf("document:secret-%02d", j),
				Relation: "viewer",
				User:     fmt.Sprintf("user:alice-%02d", j),
			})
			if err != nil {
				t.Fatalf("cross Allow target %02d source %02d: %v", i, j, err)
			}
			if crossAllowed {
				t.Fatalf("concurrent migration crossed: target-%02d can access source-%02d secret", i, j)
			}
		}

		sourceSnapshot, err := store.ReadSnapshot(ctx, source)
		if err != nil {
			t.Fatalf("ReadSnapshot %s: %v", source, err)
		}
		if len(sourceSnapshot.Tuples) != 2 {
			t.Fatalf("source %s changed during migration: %d tuples", source, len(sourceSnapshot.Tuples))
		}
	}
}

func TestConcurrentMigrationsSharingTargetRemainAtomic(t *testing.T) {
	ctx := context.Background()
	store := NewMemoryStore()
	migrator := NewMigrator(store)
	const sources = 8
	const target = "shared-target"

	for i := 0; i < sources; i++ {
		source := fmt.Sprintf("source-%02d", i)
		store.SeedModel(testModel(source, fmt.Sprintf("model-%02d", i), "model", testEpoch))
		store.SeedTuple(testTuple(source, fmt.Sprintf("document:shared-secret-%02d", i), "viewer", fmt.Sprintf("user:shared-alice-%02d", i)))
	}

	var wg sync.WaitGroup
	errCh := make(chan error, sources)
	for i := 0; i < sources; i++ {
		wg.Add(1)
		go func(index int) {
			defer wg.Done()
			_, err := migrator.Migrate(ctx, Request{
				SourceTenant: fmt.Sprintf("source-%02d", index),
				TargetTenant: target,
				Mode:         ModeCopyRelationships,
			})
			if err != nil {
				errCh <- err
			}
		}(i)
	}
	wg.Wait()
	close(errCh)
	for err := range errCh {
		t.Fatal(err)
	}

	snapshot, err := store.ReadSnapshot(ctx, target)
	if err != nil {
		t.Fatalf("ReadSnapshot shared target: %v", err)
	}
	if violations := CheckIsolation(target, snapshot); len(violations) != 0 {
		t.Fatalf("shared target violations: %v", violations)
	}
	if len(snapshot.Tuples) != sources {
		t.Fatalf("shared target tuples = %d, want %d", len(snapshot.Tuples), sources)
	}

	authorizer := NewDirectAuthorizer(store)
	for i := 0; i < sources; i++ {
		allowed, err := authorizer.Allow(ctx, target, Check{
			Object:   fmt.Sprintf("document:shared-secret-%02d", i),
			Relation: "viewer",
			User:     fmt.Sprintf("user:shared-alice-%02d", i),
		})
		if err != nil {
			t.Fatalf("shared target Allow %d: %v", i, err)
		}
		if !allowed {
			t.Fatalf("shared target missing migration from source %d", i)
		}
	}
}

func TestHundredConsecutiveMigrationsNoPrivilegeEscalation(t *testing.T) {
	ctx := context.Background()
	store := NewMemoryStore()
	migrator := NewMigrator(store)
	const iterations = 100

	var maxDuration time.Duration
	for i := 0; i < iterations; i++ {
		source := fmt.Sprintf("tenant-a-%03d", i)
		target := fmt.Sprintf("tenant-b-%03d", i)
		object := fmt.Sprintf("document:secret-%03d", i)
		user := fmt.Sprintf("user:alice-%03d", i)

		store.SeedModel(testModel(source, fmt.Sprintf("model-%03d", i), "model", testEpoch.Add(time.Duration(i)*time.Millisecond)))
		store.SeedTuple(testTuple(source, object, "viewer", user))

		result, err := migrator.Migrate(ctx, Request{
			SourceTenant: source,
			TargetTenant: target,
			Mode:         ModeCopyRelationships,
		})
		if err != nil {
			t.Fatalf("migration %d failed: %v", i, err)
		}
		if result.TuplesCopied != 1 {
			t.Fatalf("migration %d copied %d tuples, want 1", i, result.TuplesCopied)
		}
		if result.Duration >= DefaultMigrationTimeout {
			t.Fatalf("migration %d duration %s exceeds %s", i, result.Duration, DefaultMigrationTimeout)
		}
		if result.Duration > maxDuration {
			maxDuration = result.Duration
		}

		allowed, err := NewDirectAuthorizer(store).Allow(ctx, target, Check{Object: object, Relation: "viewer", User: user})
		if err != nil {
			t.Fatalf("diagonal check %d: %v", i, err)
		}
		if !allowed {
			t.Fatalf("migration %d did not preserve its own relationship", i)
		}
	}

	authorizer := NewDirectAuthorizer(store)
	for targetIndex := 0; targetIndex < iterations; targetIndex++ {
		target := fmt.Sprintf("tenant-b-%03d", targetIndex)
		snapshot, err := store.ReadSnapshot(ctx, target)
		if err != nil {
			t.Fatalf("ReadSnapshot %s: %v", target, err)
		}
		if violations := CheckIsolation(target, snapshot); len(violations) != 0 {
			t.Fatalf("%s isolation violations: %v", target, violations)
		}
		if len(snapshot.Tuples) != 1 {
			t.Fatalf("%s contains %d tuples, want exactly its own migrated tuple", target, len(snapshot.Tuples))
		}

		for sourceIndex := 0; sourceIndex < iterations; sourceIndex++ {
			check := Check{
				Object:   fmt.Sprintf("document:secret-%03d", sourceIndex),
				Relation: "viewer",
				User:     fmt.Sprintf("user:alice-%03d", sourceIndex),
			}
			allowed, err := authorizer.Allow(ctx, target, check)
			if err != nil {
				t.Fatalf("matrix target=%03d source=%03d: %v", targetIndex, sourceIndex, err)
			}
			want := targetIndex == sourceIndex
			if allowed != want {
				t.Fatalf("cross-tenant authorization after 100 migrations: target-%03d -> source-%03d allowed=%v want=%v",
					targetIndex, sourceIndex, allowed, want)
			}
		}
	}

	entries := migrator.Journal().List()
	if len(entries) != iterations {
		t.Fatalf("journal entries = %d, want %d", len(entries), iterations)
	}
	for _, entry := range entries {
		if entry.Result.Status != "committed" || entry.RolledBack {
			t.Fatalf("unexpected journal entry: %+v", entry.Result)
		}
	}
	t.Logf("100 rotating migrations passed; max measured migration duration=%s", maxDuration)
}

func TestHundredRepeatedMigrationsSamePairStayIdempotentAndFast(t *testing.T) {
	ctx := context.Background()
	store := NewMemoryStore()
	migrator := NewMigrator(store)
	source := "same-source"
	target := "same-target"
	store.SeedModel(testModel(source, "same-model", "model", testEpoch))
	for i := 0; i < 10; i++ {
		store.SeedTuple(testTuple(source, fmt.Sprintf("document:item-%02d", i), "viewer", fmt.Sprintf("user:user-%02d", i)))
	}

	var maxDuration time.Duration
	for i := 0; i < 100; i++ {
		result, err := migrator.Migrate(ctx, Request{
			SourceTenant: source,
			TargetTenant: target,
			Mode:         ModeCopyRelationships,
		})
		if err != nil {
			t.Fatalf("repeated migration %d: %v", i, err)
		}
		if result.TuplesCopied != 10 {
			t.Fatalf("iteration %d copied %d tuples, want 10", i, result.TuplesCopied)
		}
		if result.Duration >= DefaultMigrationTimeout {
			t.Fatalf("iteration %d duration %s exceeds 1s", i, result.Duration)
		}
		if result.Duration > maxDuration {
			maxDuration = result.Duration
		}
	}

	snapshot, err := store.ReadSnapshot(ctx, target)
	if err != nil {
		t.Fatalf("ReadSnapshot target: %v", err)
	}
	if len(snapshot.Tuples) != 10 {
		t.Fatalf("repeated migrations created %d tuples, want exactly 10", len(snapshot.Tuples))
	}
	for i := 0; i < 10; i++ {
		allowed, err := NewDirectAuthorizer(store).Allow(ctx, target, Check{
			Object:   fmt.Sprintf("document:item-%02d", i),
			Relation: "viewer",
			User:     fmt.Sprintf("user:user-%02d", i),
		})
		if err != nil {
			t.Fatalf("repeat check %d: %v", i, err)
		}
		if !allowed {
			t.Fatalf("item %d missing after 100 repeated migrations", i)
		}
	}
	t.Logf("100 repeated migrations passed; max measured duration=%s", maxDuration)
}

func TestMigrationRecordsNeverContainUnscopedSourceMarkers(t *testing.T) {
	store := NewMemoryStore()
	migrator := NewMigrator(store)
	source := "audit-source"
	target := "audit-target"
	store.SeedModel(testModel(source, "audit-model", "model", testEpoch))
	store.SeedTuple(testTuple(source, "document:alpha", "viewer", "user:alpha"))

	if _, err := migrator.Migrate(context.Background(), Request{
		SourceTenant: source,
		TargetTenant: target,
		Mode:         ModeCopyRelationships,
	}); err != nil {
		t.Fatalf("Migrate: %v", err)
	}

	targetSnapshot, err := store.ReadSnapshot(context.Background(), target)
	if err != nil {
		t.Fatalf("ReadSnapshot: %v", err)
	}
	for _, tuple := range targetSnapshot.Tuples {
		serialized := fmt.Sprintf("%s|%s|%s|%s", tuple.Tenant, tuple.Object, tuple.Relation, tuple.User)
		if strings.Contains(serialized, source) {
			t.Fatalf("target record retains source tenant marker: %s", serialized)
		}
	}
}

func TestBulkMigrationOneThousandTuplesWithinOneSecond(t *testing.T) {
	ctx := context.Background()
	store := NewMemoryStore()
	migrator := NewMigrator(store)
	const tupleCount = 1000
	source := "bulk-source"
	target := "bulk-target"
	store.SeedModel(testModel(source, "bulk-model", "model", testEpoch))
	for i := 0; i < tupleCount; i++ {
		store.SeedTuple(testTuple(
			source,
			fmt.Sprintf("document:bulk-%04d", i),
			"viewer",
			fmt.Sprintf("user:bulk-user-%04d", i),
		))
	}

	startedAt := time.Now()
	result, err := migrator.Migrate(ctx, Request{
		SourceTenant: source,
		TargetTenant: target,
		Mode:         ModeCopyRelationships,
	})
	wallDuration := time.Since(startedAt)
	if err != nil {
		t.Fatalf("bulk migration: %v", err)
	}
	if result.TuplesCopied != tupleCount {
		t.Fatalf("TuplesCopied = %d, want %d", result.TuplesCopied, tupleCount)
	}
	if result.Duration >= DefaultMigrationTimeout || wallDuration >= DefaultMigrationTimeout {
		t.Fatalf("bulk migration too slow: measured=%s wall=%s budget=%s",
			result.Duration, wallDuration, DefaultMigrationTimeout)
	}

	snapshot, err := store.ReadSnapshot(ctx, target)
	if err != nil {
		t.Fatalf("ReadSnapshot target: %v", err)
	}
	if len(snapshot.Tuples) != tupleCount {
		t.Fatalf("target tuple count = %d, want %d", len(snapshot.Tuples), tupleCount)
	}
	if violations := CheckIsolation(target, snapshot); len(violations) != 0 {
		t.Fatalf("bulk isolation violations: %v", violations)
	}
	t.Logf("1000-tuple migration measured=%s wall=%s", result.Duration, wallDuration)
}
