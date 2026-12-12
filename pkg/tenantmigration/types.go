package tenantmigration

import (
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"sync/atomic"
	"time"
)

// DefaultMigrationTimeout is the accepted end-to-end budget for one small
// tenant migration. Callers may override it through Request.Timeout.
const DefaultMigrationTimeout = time.Second

var (
	// ErrInvalidRequest indicates that a migration request violates the
	// tenant-scoping or mode rules.
	ErrInvalidRequest = errors.New("tenantmigration: invalid migration request")
	// ErrModelNotFound indicates that the source tenant has no model to migrate.
	ErrModelNotFound = errors.New("tenantmigration: authorization model not found")
	// ErrMigrationFailed wraps every transaction, verification, or commit failure.
	ErrMigrationFailed = errors.New("tenantmigration: migration failed")
	// ErrRollbackNotFound indicates that no durable in-memory journal entry exists.
	ErrRollbackNotFound = errors.New("tenantmigration: rollback journal entry not found")
	// ErrRollbackUnsupported indicates that the backend cannot restore a snapshot.
	ErrRollbackUnsupported = errors.New("tenantmigration: snapshot rollback is not supported by the backend")
)

// Mode selects what a migration is allowed to copy. ModelOnly is the safe
// default: an authorization model is migrated without copying relationship
// tuples between tenant partitions.
type Mode string

const (
	ModeModelOnly         Mode = "model_only"
	ModeCopyRelationships Mode = "copy_relationships"
)

// Request describes one tenant-to-tenant migration. Tenant identifiers are
// OpenFGA store IDs and are the authoritative isolation boundary.
type Request struct {
	MigrationID    string
	IdempotencyKey string
	SourceTenant   string
	TargetTenant   string
	Mode           Mode
	// Timeout zero uses the migrator default. A negative value disables the
	// migrator context deadline.
	Timeout time.Duration
}

// Model is the tenant-scoped authorization model payload.
type Model struct {
	Tenant        string
	ID            string
	SchemaVersion string
	Definition    string
	CreatedAt     time.Time
}

// Validate checks the fields required for a model migration.
func (m Model) Validate() error {
	if !validTenantID(m.Tenant) {
		return fmt.Errorf("%w: model tenant is empty or invalid", ErrInvalidRequest)
	}
	if strings.TrimSpace(m.ID) == "" {
		return fmt.Errorf("%w: model ID is empty", ErrInvalidRequest)
	}
	if strings.TrimSpace(m.Definition) == "" {
		return fmt.Errorf("%w: model definition is empty", ErrInvalidRequest)
	}
	return nil
}

// Key uniquely identifies a model inside its tenant partition.
func (m Model) Key() string {
	return m.Tenant + "\x00" + m.ID
}

// Tuple is one relationship tuple in an OpenFGA store.
type Tuple struct {
	Tenant   string
	Object   string
	Relation string
	User     string
}

// Validate checks the tuple fields that define an authorization relation.
func (t Tuple) Validate() error {
	if !validTenantID(t.Tenant) {
		return fmt.Errorf("%w: tuple tenant is empty or invalid", ErrInvalidRequest)
	}
	if strings.TrimSpace(t.Object) == "" {
		return fmt.Errorf("%w: tuple object is empty", ErrInvalidRequest)
	}
	if strings.TrimSpace(t.Relation) == "" {
		return fmt.Errorf("%w: tuple relation is empty", ErrInvalidRequest)
	}
	if strings.TrimSpace(t.User) == "" {
		return fmt.Errorf("%w: tuple user is empty", ErrInvalidRequest)
	}
	return nil
}

// Identity identifies a relationship without its tenant partition.
func (t Tuple) Identity() string {
	return strings.Join([]string{t.Object, t.Relation, t.User}, "\x00")
}

// Key uniquely identifies a tuple including its tenant partition.
func (t Tuple) Key() string {
	return t.Tenant + "\x00" + t.Identity()
}

// Snapshot is a consistent read of one tenant's migratable state.
type Snapshot struct {
	Models []Model
	Tuples []Tuple
}

// Clone returns a copy that callers and the journal can retain safely.
func (s Snapshot) Clone() Snapshot {
	clone := Snapshot{
		Models: append([]Model(nil), s.Models...),
		Tuples: append([]Tuple(nil), s.Tuples...),
	}
	return clone
}

// Result is the committed outcome of a migration.
type Result struct {
	MigrationID    string
	IdempotencyKey string
	SourceTenant   string
	TargetTenant   string
	Mode           Mode
	Status         string
	ModelID        string
	ModelsCopied   int
	TuplesCopied   int
	StartedAt      time.Time
	CompletedAt    time.Time
	Duration       time.Duration
}

// JournalEntry is the before-image needed to undo a committed migration.
type JournalEntry struct {
	Result       Result
	BeforeTarget Snapshot
	RolledBack   bool
}

var migrationSequence atomic.Uint64

func normalizeRequest(request Request, defaultTimeout time.Duration) (Request, error) {
	request.SourceTenant = strings.TrimSpace(request.SourceTenant)
	request.TargetTenant = strings.TrimSpace(request.TargetTenant)
	request.MigrationID = strings.TrimSpace(request.MigrationID)
	request.IdempotencyKey = strings.TrimSpace(request.IdempotencyKey)

	if !validTenantID(request.SourceTenant) {
		return request, fmt.Errorf("%w: source tenant is required", ErrInvalidRequest)
	}
	if !validTenantID(request.TargetTenant) {
		return request, fmt.Errorf("%w: target tenant is required", ErrInvalidRequest)
	}
	if request.SourceTenant == request.TargetTenant {
		return request, fmt.Errorf("%w: source and target tenant must be different", ErrInvalidRequest)
	}
	if request.Mode == "" {
		request.Mode = ModeModelOnly
	}
	switch request.Mode {
	case ModeModelOnly, ModeCopyRelationships:
	default:
		return request, fmt.Errorf("%w: unsupported mode %q", ErrInvalidRequest, request.Mode)
	}
	if request.Timeout == 0 {
		request.Timeout = defaultTimeout
	}
	return request, nil
}

func validTenantID(tenant string) bool {
	if tenant == "" || len(tenant) > 1024 {
		return false
	}
	for _, r := range tenant {
		if r < 0x20 || r == 0x7f {
			return false
		}
	}
	return true
}

func latestModel(models []Model) (Model, bool) {
	if len(models) == 0 {
		return Model{}, false
	}
	latest := models[0]
	for _, candidate := range models[1:] {
		if candidate.CreatedAt.After(latest.CreatedAt) ||
			(candidate.CreatedAt.Equal(latest.CreatedAt) && candidate.ID > latest.ID) {
			latest = candidate
		}
	}
	return latest, true
}

func newMigrationID() string {
	var randomBytes [8]byte
	_, _ = rand.Read(randomBytes[:])
	return "mig_" + strconv.FormatUint(migrationSequence.Add(1), 10) + "_" + hex.EncodeToString(randomBytes[:])
}
