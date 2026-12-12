# Tenant Migration

`pkg/tenantmigration` provides a tenant-scoped migration coordinator for OpenFGA authorization models and relationship tuples.

The incident it addresses is a cross-tenant copy: a migration reads records from tenant A and writes them without rewriting or validating the tenant partition, so A's relationships become reachable in tenant B.

## Safety Model

- OpenFGA stores use the `store` ID as the tenant isolation boundary. Every migrated record is explicitly assigned to the target tenant.
- The default mode is `ModelOnly`. It copies the latest authorization model but never copies relationship tuples.
- `ModeCopyRelationships` is available only for an explicitly approved data migration. Source records are validated against the requested source tenant and rewritten to the target tenant before staging.
- Both endpoint tenant locks are acquired in lexical order. Migrations sharing a source or target cannot interleave their commit-critical sections.
- All writes for one migration are staged in a `Transaction` and become visible only at `Commit`. Any staging, validation, or commit error rolls the transaction back.
- A committed migration stores the target before-image in a `Journal`. `Migrator.RollbackMigration` restores that snapshot through `SnapshotRestorer`.
- The default request deadline and the acceptance SLO are one second. Tests assert the measured migration duration rather than only logging it.

The in-memory `MemoryStore` is a deterministic reference backend and test double. For production OpenFGA deployments, implement `Backend` with one SQL transaction per migration and make the journal/lease durable. For multiple server replicas, replace the in-process lock manager with a database advisory lock or a durable migration lease keyed by the ordered tenant pair.

## Usage

```go
store := tenantmigration.NewMemoryStore()
store.SeedModel(tenantmigration.Model{
    Tenant:      "tenant-a",
    ID:          "model-a",
    Definition:  "model\nschema 1.1\ntype user\n",
    CreatedAt:   time.Now(),
})

migrator := tenantmigration.NewMigrator(store)
result, err := migrator.Migrate(ctx, tenantmigration.Request{
    SourceTenant: "tenant-a",
    TargetTenant: "tenant-b",
})
if err != nil {
    return err
}

// Explicitly approved relationship data migration:
result, err = migrator.Migrate(ctx, tenantmigration.Request{
    SourceTenant:   "tenant-a",
    TargetTenant:   "tenant-b",
    Mode:           tenantmigration.ModeCopyRelationships,
    IdempotencyKey: "a-to-b-2026-12-12",
})

// Undo a committed migration:
err = migrator.RollbackMigration(ctx, result.MigrationID)
```

## Acceptance Tests

```bash
GOTOOLCHAIN=local go test ./pkg/tenantmigration -count=1 -v
GOTOOLCHAIN=local go test -race ./pkg/tenantmigration -count=1
```

The test suite includes:

- `TestModelOnlyMigrationPreservesTenantIsolation`: the safe default does not copy A's relationships to B.
- `TestCopyRelationshipsMigrationScopesRecordsToTarget`: explicit copies retain only the target tenant partition.
- `TestFailedStagingRollsBackTarget` and `TestFailedCommitRollsBackTarget`: injected failures leave the target before-image intact.
- `TestExplicitRollbackRestoresBeforeImage`: a committed migration can be undone and authorization checks return to the prior state.
- `TestConcurrentDisjointMigrationsDoNotCross`: 24 tenant pairs with four concurrent callers each; every cross-pair authorization check is denied.
- `TestConcurrentMigrationsSharingTargetRemainAtomic`: eight sources concurrently migrate into one target without lost or mixed commits.
- `TestHundredConsecutiveMigrationsNoPrivilegeEscalation`: 100 rotating migrations and a 100×100 authorization matrix; only diagonal source/target pairs are allowed.
- `TestHundredRepeatedMigrationsSamePairStayIdempotentAndFast`: 100 repeated migrations do not duplicate tuples and each stays below one second.
- `TestBulkMigrationOneThousandTuplesWithinOneSecond`: a 1,000-tuple migration asserts both coordinator-measured and wall-clock latency stay below one second.
- `TestHundredMigrationsAgainstOpenFGAMemoryDatastore`: the coordinator drives the real `pkg/storage/memory` datastore through `ReadPage`, `ReadAuthorizationModels`, `WriteAuthorizationModel`, and `Write` for 100 tenant pairs.
