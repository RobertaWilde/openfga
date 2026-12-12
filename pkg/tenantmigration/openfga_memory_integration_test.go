package tenantmigration

import (
	"context"
	"fmt"
	"testing"

	openfgav1 "github.com/openfga/api/proto/openfga/v1"

	"github.com/openfga/openfga/pkg/storage"
	"github.com/openfga/openfga/pkg/storage/memory"
)

type openFGAMemoryBackend struct {
	datastore storage.OpenFGADatastore
}

func newOpenFGAMemoryBackend(datastore storage.OpenFGADatastore) *openFGAMemoryBackend {
	return &openFGAMemoryBackend{datastore: datastore}
}

func (b *openFGAMemoryBackend) ReadSnapshot(ctx context.Context, tenant string) (Snapshot, error) {
	snapshot := Snapshot{}
	pageToken := ""
	for {
		page, nextToken, err := b.datastore.ReadPage(ctx, tenant, storage.ReadFilter{}, storage.ReadPageOptions{
			Pagination: storage.NewPaginationOptions(100, pageToken),
		})
		if err != nil {
			return Snapshot{}, err
		}
		for _, item := range page {
			key := item.GetKey()
			snapshot.Tuples = append(snapshot.Tuples, Tuple{
				Tenant:   tenant,
				Object:   key.GetObject(),
				Relation: key.GetRelation(),
				User:     key.GetUser(),
			})
		}
		if nextToken == "" {
			break
		}
		pageToken = nextToken
	}

	modelToken := ""
	for {
		models, nextToken, err := b.datastore.ReadAuthorizationModels(ctx, tenant, storage.ReadAuthorizationModelsOptions{
			Pagination: storage.NewPaginationOptions(100, modelToken),
		})
		if err != nil {
			return Snapshot{}, err
		}
		for _, model := range models {
			snapshot.Models = append(snapshot.Models, Model{
				Tenant:        tenant,
				ID:            model.GetId(),
				SchemaVersion: model.GetSchemaVersion(),
				Definition:    model.GetSchemaVersion(),
			})
		}
		if nextToken == "" {
			break
		}
		modelToken = nextToken
	}

	return snapshot, nil
}

func (b *openFGAMemoryBackend) Begin(context.Context) (Transaction, error) {
	return &openFGAMemoryTransaction{
		backend:      b,
		sourceModels: make(map[string]*openfgav1.AuthorizationModel),
	}, nil
}

type openFGAMemoryTransaction struct {
	backend      *openFGAMemoryBackend
	sourceModels map[string]*openfgav1.AuthorizationModel
	targetTenant string
	stagedModel  Model
	hasModel     bool
	stagedTuples []Tuple
	writtenKeys  []*openfgav1.TupleKeyWithoutCondition
}

func (tx *openFGAMemoryTransaction) ReadSnapshot(ctx context.Context, tenant string) (Snapshot, error) {
	snapshot, err := tx.backend.ReadSnapshot(ctx, tenant)
	if err != nil {
		return Snapshot{}, err
	}

	pageToken := ""
	for {
		models, nextToken, err := tx.backend.datastore.ReadAuthorizationModels(ctx, tenant, storage.ReadAuthorizationModelsOptions{
			Pagination: storage.NewPaginationOptions(100, pageToken),
		})
		if err != nil {
			return Snapshot{}, err
		}
		for _, model := range models {
			tx.sourceModels[model.GetId()] = model
		}
		if nextToken == "" {
			break
		}
		pageToken = nextToken
	}
	return snapshot, nil
}

func (tx *openFGAMemoryTransaction) PutModel(_ context.Context, model Model) error {
	if err := model.Validate(); err != nil {
		return err
	}
	tx.stagedModel = model
	tx.hasModel = true
	return nil
}

func (tx *openFGAMemoryTransaction) PutTuples(_ context.Context, tenant string, tuples []Tuple) error {
	tx.targetTenant = tenant
	for _, tuple := range tuples {
		if tuple.Tenant != tenant {
			return ErrInvalidRequest
		}
		if err := tuple.Validate(); err != nil {
			return err
		}
		tx.stagedTuples = append(tx.stagedTuples, tuple)
	}
	return nil
}

func (tx *openFGAMemoryTransaction) Commit(ctx context.Context) error {
	if tx.hasModel {
		model := tx.sourceModels[tx.stagedModel.ID]
		if model == nil {
			model = &openfgav1.AuthorizationModel{
				Id:            tx.stagedModel.ID,
				SchemaVersion: tx.stagedModel.Definition,
				TypeDefinitions: []*openfgav1.TypeDefinition{
					{Type: "user"},
				},
			}
		}
		if err := tx.backend.datastore.WriteAuthorizationModel(ctx, tx.stagedModel.Tenant, model); err != nil {
			return err
		}
	}

	if len(tx.stagedTuples) == 0 {
		return nil
	}

	keys := make(storage.Writes, 0, len(tx.stagedTuples))
	for _, tuple := range tx.stagedTuples {
		keys = append(keys, &openfgav1.TupleKey{
			Object:   tuple.Object,
			Relation: tuple.Relation,
			User:     tuple.User,
		})
	}

	batchSize := tx.backend.datastore.MaxTuplesPerWrite()
	if batchSize <= 0 {
		batchSize = storage.DefaultMaxTuplesPerWrite
	}
	for start := 0; start < len(keys); start += batchSize {
		end := min(start+batchSize, len(keys))
		if err := tx.backend.datastore.Write(ctx, tx.targetTenant, nil, keys[start:end],
			storage.WithOnDuplicateInsert(storage.OnDuplicateInsertIgnore)); err != nil {
			return err
		}
		for _, key := range keys[start:end] {
			tx.writtenKeys = append(tx.writtenKeys, &openfgav1.TupleKeyWithoutCondition{
				Object:   key.GetObject(),
				Relation: key.GetRelation(),
				User:     key.GetUser(),
			})
		}
	}
	return nil
}

func (tx *openFGAMemoryTransaction) Rollback(ctx context.Context) error {
	if len(tx.writtenKeys) == 0 || tx.targetTenant == "" {
		return nil
	}
	return tx.backend.datastore.Write(ctx, tx.targetTenant, tx.writtenKeys, nil,
		storage.WithOnMissingDelete(storage.OnMissingDeleteIgnore))
}

func TestHundredMigrationsAgainstOpenFGAMemoryDatastore(t *testing.T) {
	ctx := context.Background()
	datastore := memory.New()
	migrator := NewMigrator(newOpenFGAMemoryBackend(datastore))
	const iterations = 100

	for i := 0; i < iterations; i++ {
		source := fmt.Sprintf("fga-source-%03d", i)
		target := fmt.Sprintf("fga-target-%03d", i)
		modelID := fmt.Sprintf("fga-model-%03d", i)
		object := fmt.Sprintf("document:real-secret-%03d", i)
		user := fmt.Sprintf("user:real-alice-%03d", i)

		sourceModel := &openfgav1.AuthorizationModel{
			Id:            modelID,
			SchemaVersion: "1.1",
			TypeDefinitions: []*openfgav1.TypeDefinition{
				{Type: "user"},
				{Type: "document"},
			},
		}
		if err := datastore.WriteAuthorizationModel(ctx, source, sourceModel); err != nil {
			t.Fatalf("seed source model %d: %v", i, err)
		}
		if err := datastore.Write(ctx, source, nil, storage.Writes{
			{Object: object, Relation: "viewer", User: user},
		}); err != nil {
			t.Fatalf("seed source tuple %d: %v", i, err)
		}

		result, err := migrator.Migrate(ctx, Request{
			SourceTenant: source,
			TargetTenant: target,
			Mode:         ModeCopyRelationships,
		})
		if err != nil {
			t.Fatalf("real datastore migration %d: %v", i, err)
		}
		if result.Duration >= DefaultMigrationTimeout {
			t.Fatalf("real datastore migration %d duration %s exceeds 1s", i, result.Duration)
		}

		targetTuples, nextToken, err := datastore.ReadPage(ctx, target, storage.ReadFilter{}, storage.ReadPageOptions{
			Pagination: storage.NewPaginationOptions(100, ""),
		})
		if err != nil {
			t.Fatalf("read target tuples %d: %v", i, err)
		}
		if nextToken != "" {
			t.Fatalf("target %d pagination token %q unexpectedly non-empty", i, nextToken)
		}
		if len(targetTuples) != 1 {
			t.Fatalf("target %d tuple count = %d, want 1", i, len(targetTuples))
		}
		key := targetTuples[0].GetKey()
		if key.GetObject() != object || key.GetRelation() != "viewer" || key.GetUser() != user {
			t.Fatalf("target %d copied wrong key: %+v", i, key)
		}

		targetModel, err := datastore.FindLatestAuthorizationModel(ctx, target)
		if err != nil {
			t.Fatalf("read target model %d: %v", i, err)
		}
		if targetModel.GetId() != modelID || len(targetModel.GetTypeDefinitions()) != 2 {
			t.Fatalf("target model %d = id %q types %d, want %q and 2 types",
				i, targetModel.GetId(), len(targetModel.GetTypeDefinitions()), modelID)
		}
	}

	for i := 0; i < iterations; i++ {
		target := fmt.Sprintf("fga-target-%03d", i)
		page, _, err := datastore.ReadPage(ctx, target, storage.ReadFilter{}, storage.ReadPageOptions{
			Pagination: storage.NewPaginationOptions(100, ""),
		})
		if err != nil {
			t.Fatalf("final read target %d: %v", i, err)
		}
		if len(page) != 1 {
			t.Fatalf("final target %d tuple count = %d", i, len(page))
		}
		for j := 0; j < iterations; j++ {
			if i == j {
				continue
			}
			crossObject := fmt.Sprintf("document:real-secret-%03d", j)
			crossUser := fmt.Sprintf("user:real-alice-%03d", j)
			key := page[0].GetKey()
			if key.GetObject() == crossObject && key.GetUser() == crossUser {
				t.Fatalf("real datastore cross-tenant leak: %s contains source %d tuple", target, j)
			}
		}
	}
}

func TestOpenFGAMemoryAdapterImplementsBackend(t *testing.T) {
	var _ Backend = newOpenFGAMemoryBackend(memory.New())
	var _ Transaction = &openFGAMemoryTransaction{}
}
