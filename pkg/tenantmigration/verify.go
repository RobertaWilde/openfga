package tenantmigration

import (
	"context"
	"fmt"
)

// IsolationViolation describes a record stored in the wrong tenant partition.
type IsolationViolation struct {
	Tenant       string
	Kind         string
	Identity     string
	ActualTenant string
}

func (v IsolationViolation) Error() string {
	return fmt.Sprintf("tenant isolation violation in %s: %s %q has tenant %q",
		v.Tenant, v.Kind, v.Identity, v.ActualTenant)
}

// CheckIsolation verifies that every record in a snapshot belongs to tenant.
func CheckIsolation(tenant string, snapshot Snapshot) []IsolationViolation {
	violations := make([]IsolationViolation, 0)
	for _, model := range snapshot.Models {
		if model.Tenant != tenant {
			violations = append(violations, IsolationViolation{
				Tenant:       tenant,
				Kind:         "model",
				Identity:     model.ID,
				ActualTenant: model.Tenant,
			})
		}
	}
	for _, tuple := range snapshot.Tuples {
		if tuple.Tenant != tenant {
			violations = append(violations, IsolationViolation{
				Tenant:       tenant,
				Kind:         "tuple",
				Identity:     tuple.Identity(),
				ActualTenant: tuple.Tenant,
			})
		}
	}
	return violations
}

// Check is a direct relationship authorization query.
type Check struct {
	Object   string
	Relation string
	User     string
}

// Authorizer evaluates migrated direct relationships. The full OpenFGA graph
// resolver can be used in production; this interface gives migration tests
// an independent end-to-end assertion over the stored partition.
type Authorizer interface {
	Allow(ctx context.Context, tenant string, check Check) (bool, error)
}

// DirectAuthorizer checks exact relationship tuples in one tenant snapshot.
type DirectAuthorizer struct {
	backend Backend
}

// NewDirectAuthorizer creates a direct-tuple authorizer.
func NewDirectAuthorizer(backend Backend) *DirectAuthorizer {
	return &DirectAuthorizer{backend: backend}
}

// Allow reports whether the exact tuple exists in the requested tenant.
func (a *DirectAuthorizer) Allow(ctx context.Context, tenant string, check Check) (bool, error) {
	if !validTenantID(tenant) {
		return false, fmt.Errorf("%w: tenant is required", ErrInvalidRequest)
	}
	if check.Object == "" || check.Relation == "" || check.User == "" {
		return false, fmt.Errorf("%w: check fields are required", ErrInvalidRequest)
	}

	snapshot, err := a.backend.ReadSnapshot(ctx, tenant)
	if err != nil {
		return false, err
	}
	for _, tuple := range snapshot.Tuples {
		if tuple.Tenant != tenant {
			return false, IsolationViolation{
				Tenant:       tenant,
				Kind:         "tuple",
				Identity:     tuple.Identity(),
				ActualTenant: tuple.Tenant,
			}
		}
		if tuple.Object == check.Object && tuple.Relation == check.Relation && tuple.User == check.User {
			return true, nil
		}
	}
	return false, nil
}
