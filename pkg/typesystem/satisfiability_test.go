package typesystem

import (
	"context"
	"sync"
	"testing"

	"github.com/stretchr/testify/require"

	parser "github.com/openfga/language/pkg/go/transformer"

	"github.com/openfga/openfga/pkg/testutils"
)

func TestUnsatisfiableRelations(t *testing.T) {
	t.Parallel()

	tests := map[string]struct {
		model  string
		reason string
	}{
		"difference_of_identical_relations": {
			model: `
				model
					schema 1.1
				type user
				type document
					relations
						define editor: [user]
						define viewer: editor but not editor`,
			reason: "difference subtracts a superset of its base",
		},
		"difference_of_alias_and_relation": {
			model: `
				model
					schema 1.1
				type user
				type document
					relations
						define editor: [user]
						define other: editor
						define viewer: editor but not other`,
			reason: "difference subtracts a superset of its base",
		},
		"subtract_union_covers_base": {
			model: `
				model
					schema 1.1
				type user
				type document
					relations
						define editor: [user]
						define admin: [user]
						define viewer: editor but not (editor or admin)`,
			reason: "difference subtracts a superset of its base",
		},
		"intersection_of_disjoint_subject_types": {
			model: `
				model
					schema 1.1
				type user
				type group
				type document
					relations
						define editor: [user]
						define owner: [group]
						define viewer: editor and owner`,
			reason: "intersection operands have disjoint subject types",
		},
		"difference_intersected_with_subtrahend": {
			model: `
				model
					schema 1.1
				type user
				type document
					relations
						define editor: [user]
						define blocked: [user]
						define viewer: (editor but not blocked) and blocked`,
			reason: "intersection contains a difference whose subtrahend is required by another operand",
		},
		"nested_difference_is_empty": {
			model: `
				model
					schema 1.1
				type user
				type document
					relations
						define editor: [user]
						define viewer: (editor but not editor) or (editor but not editor)`,
			reason: "every union operand is unsatisfiable",
		},
	}

	for name, test := range tests {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			model := testutils.MustTransformDSLToProtoWithID(test.model)
			_, err := NewAndValidate(context.Background(), model)
			require.ErrorIs(t, err, ErrUnsatisfiableRelation)
			require.ErrorContains(t, err, test.reason)
			require.ErrorContains(t, err, "the definition of relation")
		})
	}
}

func TestSatisfiableRelationsAreNotRejected(t *testing.T) {
	t.Parallel()

	tests := map[string]string{
		"difference_with_distinct_relations": `
			model
				schema 1.1
			type user
			type document
				relations
					define editor: [user]
					define blocked: [user]
					define viewer: editor but not blocked`,
		"intersection_with_overlapping_subject_types": `
			model
				schema 1.1
			type user
			type document
				relations
					define editor: [user]
					define owner: [user, group#member]
					define viewer: editor and owner
			type group
				relations
					define member: [user]`,
		"union_with_one_satisfiable_operand": `
			model
				schema 1.1
			type user
			type document
				relations
					define editor: [user]
					define viewer: (editor but not editor) or editor`,
		"difference_only_removes_part_of_base": `
			model
				schema 1.1
			type user
			type document
				relations
					define editor: [user]
					define admin: [user]
					define viewer: (editor or admin) but not editor`,
		"recursive_ttu_with_direct_entrypoint": `
			model
				schema 1.1
			type user
			type folder
				relations
					define parent: [folder]
					define viewer: [user] or viewer from parent`,
	}

	for name, modelString := range tests {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			model := parser.MustTransformDSLToProto(modelString)
			_, err := NewAndValidate(context.Background(), model)
			require.NoError(t, err)
		})
	}
}

func TestSatisfiabilitySkipsMalformedRewrite(t *testing.T) {
	t.Parallel()

	model := testutils.MustTransformDSLToProtoWithID(`
		model
			schema 1.1
		type user
		type document
			relations
				define editor: [user]
				define viewer: editor and editor`)

	for _, typeDefinition := range model.GetTypeDefinitions() {
		if typeDefinition.GetType() != "document" {
			continue
		}

		typeDefinition.Relations["viewer"] = nil
	}

	require.NotPanics(t, func() {
		_, err := NewAndValidate(context.Background(), model)
		require.ErrorIs(t, err, ErrInvalidUsersetRewrite)
	})
}

func TestSatisfiabilityConcurrentValidation(t *testing.T) {
	t.Parallel()

	const workers = 32
	model := testutils.MustTransformDSLToProtoWithID(`
		model
			schema 1.1
		type user
		type group
		type document
			relations
				define editor: [user]
				define owner: [group]
				define viewer: editor and owner`)

	var waitGroup sync.WaitGroup
	waitGroup.Add(workers)
	errs := make(chan error, workers)

	for i := 0; i < workers; i++ {
		go func() {
			defer waitGroup.Done()
			_, err := NewAndValidate(context.Background(), model)
			errs <- err
		}()
	}

	waitGroup.Wait()
	close(errs)

	for err := range errs {
		require.ErrorIs(t, err, ErrUnsatisfiableRelation)
		require.Contains(t, err.Error(), "disjoint subject types")
	}
}
