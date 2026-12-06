// Package migration implements the installation and cutover boundary of
// 02-contracts.md V2-C27: an existing deployment's carrier, remote
// environments, controlled CLIs and Secret references are classified into
// drafts, unmapped items are refused with their reason, and the switch pauses
// claims, drains in-flight attempts and verifies the new deployment's
// registration first. A failed switch pauses new dispatch and rolls the
// verified configuration back; it never replays a business task.
//
// The migration surface only reads the other faces. It creates no Job, claims
// no task and rewrites no attempt row, which is what keeps the shadow
// verification and the rollback free of business side effects.
package migration

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"regexp"
	"sort"
	"strings"
	"time"
)

// Class is the four-way classification of an existing deployment's facts
// (02-contracts.md V2-C27).
type Class string

const (
	ClassCarrier     Class = "carrier"
	ClassEnvironment Class = "environment"
	ClassCLI         Class = "cli"
	ClassSecret      Class = "secret"
)

// Status is one import draft's lifecycle. "cutover" is the only state in which
// the draft's configuration is the deployment's active one.
type Status string

const (
	// StatusDraft is a fully mapped draft, ready to cut over.
	StatusDraft Status = "draft"
	// StatusBlocked is a draft with at least one unmapped item. It is kept so
	// the operator can see exactly what did not map, but it never cuts over.
	StatusBlocked Status = "blocked"
	// StatusCutoverRunning is the transient state between the pause and the
	// verdict; a process that exits here leaves it for Restore to mark failed.
	StatusCutoverRunning Status = "cutover_running"
	// StatusCutover is the active configuration.
	StatusCutover Status = "cutover"
	// StatusFailed is a cutover that drained or verified unsuccessfully. The
	// verified configuration is rolled back and new dispatch stays paused.
	StatusFailed Status = "failed"
	// StatusRolledBack is a cutover reverted on request. New dispatch stays
	// paused until an operator resumes it.
	StatusRolledBack Status = "rolled_back"
)

// Item is one fact of the existing deployment. Only the field its class maps
// is read; any other field is an unmapped item rather than a silently ignored
// setting, so a legacy key cannot disappear from the import.
type Item struct {
	Class Class  `json:"class"`
	Name  string `json:"name,omitempty"`

	// Carrier.
	Image string `json:"image,omitempty"`

	// Remote environment. The environment id is the registry's identity; an
	// endpoint or state root is not an identity (02-contracts.md V2-C15).
	EnvironmentID string `json:"environment_id,omitempty"`

	// Controlled CLI release selection.
	CLIID    string `json:"cli_id,omitempty"`
	Version  string `json:"version,omitempty"`
	Platform string `json:"platform,omitempty"`

	// Secret reference and the Agent configuration scope it belongs to.
	ServerID    string `json:"server_id,omitempty"`
	WorkspaceID string `json:"workspace_id,omitempty"`
	Backend     string `json:"backend,omitempty"`
	Profile     string `json:"profile,omitempty"`
	SecretRef   string `json:"secret_ref,omitempty"`
	Revision    uint64 `json:"revision,omitempty"`

	// Content is a legacy inline secret. It is refused, never stored: the
	// imported draft may carry a reference only (02-contracts.md V2-C22).
	Content json.RawMessage `json:"content,omitempty"`

	// present records every JSON key the item carried. Classification uses it
	// together with the non-zero struct fields, so a field another class reads
	// is refused instead of being silently dropped.
	present map[string]json.RawMessage `json:"-"`
}

// classFields is the key set each class reads. A key outside it is an
// unmapped field even when another class would read it (V2-C27: 未映射项显式
// 报错).
var classFields = map[Class]map[string]bool{
	ClassCarrier: {
		"class": true, "name": true, "image": true,
	},
	ClassEnvironment: {
		"class": true, "name": true, "environment_id": true,
	},
	ClassCLI: {
		"class": true, "name": true, "cli_id": true, "version": true, "platform": true,
	},
	ClassSecret: {
		"class": true, "name": true, "server_id": true, "workspace_id": true,
		"backend": true, "profile": true, "secret_ref": true, "revision": true,
		"content": true,
	},
}

// UnmarshalJSON keeps every key the item actually carried, so classification
// can refuse a key the chosen class does not read instead of letting
// decodeAdminBody's unknown-field error hide which item was wrong.
func (i *Item) UnmarshalJSON(raw []byte) error {
	type alias Item
	var decoded alias
	if err := json.Unmarshal(raw, &decoded); err != nil {
		return err
	}
	var all map[string]json.RawMessage
	if err := json.Unmarshal(raw, &all); err != nil {
		return err
	}
	decoded.present = all
	*i = Item(decoded)
	return nil
}

// unmappedFields names the keys this item carries that its class does not
// read. Presence is the union of the JSON keys and the non-zero struct fields:
// a Go caller that sets a field of another class is refused by the same rule,
// and an explicit zero value in JSON is still an appearance.
func (i *Item) unmappedFields() []string {
	allowed, ok := classFields[i.Class]
	if !ok {
		return nil
	}
	seen := map[string]bool{}
	for key := range i.present {
		seen[key] = true
	}
	for key, present := range map[string]bool{
		"name":           i.Name != "",
		"image":          i.Image != "",
		"environment_id": i.EnvironmentID != "",
		"cli_id":         i.CLIID != "",
		"version":        i.Version != "",
		"platform":       i.Platform != "",
		"server_id":      i.ServerID != "",
		"workspace_id":   i.WorkspaceID != "",
		"backend":        i.Backend != "",
		"profile":        i.Profile != "",
		"secret_ref":     i.SecretRef != "",
		"revision":       i.Revision != 0,
		"content":        len(i.Content) > 0,
	} {
		if present {
			seen[key] = true
		}
	}
	var fields []string
	for key := range seen {
		if !allowed[key] {
			fields = append(fields, key)
		}
	}
	sort.Strings(fields)
	return fields
}

// Inventory is the POST /admin/migration/imports body: one existing
// deployment's facts. ServerID names the source whose new registration the
// cutover verifies; items may name one too.
type Inventory struct {
	Note     string `json:"note,omitempty"`
	ServerID string `json:"server_id,omitempty"`
	Items    []Item `json:"items"`
}

// ItemView is one mapped item and the object it resolves to.
type ItemView struct {
	Class  Class  `json:"class"`
	Name   string `json:"name"`
	Target Target `json:"target"`
}

// Target names the existing deployment object an item maps to. Each class
// fills its own fields; the rest stay empty.
type Target struct {
	Carrier string `json:"carrier,omitempty"`

	EnvironmentID string `json:"environment_id,omitempty"`

	CLIID    string `json:"cli_id,omitempty"`
	Version  string `json:"version,omitempty"`
	Platform string `json:"platform,omitempty"`

	ServerID    string `json:"server_id,omitempty"`
	WorkspaceID string `json:"workspace_id,omitempty"`
	Backend     string `json:"backend,omitempty"`
	Profile     string `json:"profile,omitempty"`
	SecretRef   string `json:"secret_ref,omitempty"`
	Revision    uint64 `json:"revision,omitempty"`
}

// Unmapped is one item the classification could not resolve, with the reason
// an operator has to fix before the draft can cut over.
type Unmapped struct {
	Class  Class  `json:"class,omitempty"`
	Name   string `json:"name,omitempty"`
	Reason string `json:"reason"`
}

// CLISelection is one verified CLI artifact selection.
type CLISelection struct {
	CLIID     string   `json:"cli_id"`
	ServerID  string   `json:"server_id"`
	Version   string   `json:"version"`
	Platforms []string `json:"platforms"`
}

// SecretSelection is one Agent configuration revision, represented by its
// reference only.
type SecretSelection struct {
	ServerID    string `json:"server_id"`
	WorkspaceID string `json:"workspace_id"`
	Backend     string `json:"backend"`
	Profile     string `json:"profile,omitempty"`
	SecretRef   string `json:"secret_ref"`
	Revision    uint64 `json:"revision"`
}

// Configuration is one verified deployment generation: what the deployment
// runs, never the Secret content behind it.
type Configuration struct {
	Generation   uint64            `json:"generation"`
	Note         string            `json:"note,omitempty"`
	RecordID     string            `json:"record_id,omitempty"`
	Carrier      string            `json:"carrier"`
	Environments []string          `json:"environments"`
	CLIs         []CLISelection    `json:"clis"`
	Secrets      []SecretSelection `json:"secrets"`
	VerifiedAt   time.Time         `json:"verified_at"`
}

// Verification is one shadow check's answer. Failed checks keep their reason;
// a verification never mutates the object it checked.
type Verification struct {
	Check      string    `json:"check"`
	Subject    string    `json:"subject"`
	OK         bool      `json:"ok"`
	Detail     string    `json:"detail,omitempty"`
	ObservedAt time.Time `json:"observed_at"`
}

// Flights records the claim pause and the in-flight drain that precede a
// cutover. The counts are evidence that no task was in flight at the switch.
type Flights struct {
	PausedAt           time.Time `json:"paused_at,omitempty"`
	InflightAtPause    int       `json:"inflight_at_pause"`
	DrainedAt          time.Time `json:"drained_at,omitempty"`
	InflightAfterDrain int       `json:"inflight_after_drain"`
	Drained            bool      `json:"drained"`
	DrainTimeout       string    `json:"drain_timeout"`
}

// AuditEntry is one migration action an operator can later read.
type AuditEntry struct {
	At     time.Time `json:"at"`
	Actor  string    `json:"actor,omitempty"`
	Action string    `json:"action"`
	Result string    `json:"result"`
	Detail string    `json:"detail,omitempty"`
}

// Audit actions and results.
const (
	AuditImport   = "import"
	AuditCutover  = "cutover"
	AuditRollback = "rollback"
	AuditPause    = "pause_claims"
	AuditResume   = "resume_claims"

	AuditOK       = "ok"
	AuditFailed   = "failed"
	AuditRejected = "rejected"
)

// auditRetention bounds one record's history.
const auditRetention = 64

// Record is one import draft and its cutover history. Items/Unmapped are the
// classification; Configuration fields are written only after verification.
type Record struct {
	ID        string    `json:"id"`
	Status    Status    `json:"status"`
	Note      string    `json:"note,omitempty"`
	ServerID  string    `json:"server_id,omitempty"`
	Actor     string    `json:"actor,omitempty"`
	CreatedAt time.Time `json:"created_at"`
	UpdatedAt time.Time `json:"updated_at"`
	Revision  uint64    `json:"revision"`

	Items    []ItemView `json:"items"`
	Unmapped []Unmapped `json:"unmapped"`

	Previous *Configuration `json:"previous,omitempty"`
	Active   *Configuration `json:"active,omitempty"`
	// Idle lists the previous generation's Secret references the imported
	// configuration dropped. Foreman never revokes an upstream credential
	// itself; the cutover reports what the operator still has to revoke.
	Idle []SecretSelection `json:"idle_secrets,omitempty"`

	Verifications []Verification `json:"verifications,omitempty"`
	Flights       Flights        `json:"flights"`
	ClaimsPaused  bool           `json:"claims_paused"`
	PauseReason   string         `json:"pause_reason,omitempty"`
	LastError     string         `json:"last_error,omitempty"`
	History       []AuditEntry   `json:"history,omitempty"`
}

// State is the deployment-wide migration state. It survives a process restart
// so a failed cutover leaves new dispatch paused instead of silently resuming.
type State struct {
	Active       *Configuration `json:"active,omitempty"`
	Generation   uint64         `json:"generation"`
	ClaimsPaused bool           `json:"claims_paused"`
	PauseReason  string         `json:"pause_reason,omitempty"`
	UpdatedAt    time.Time      `json:"updated_at,omitempty"`
	History      []AuditEntry   `json:"history,omitempty"`
}

// ClaimsView is the GET /admin/migration/claims answer.
type ClaimsView struct {
	Paused   bool   `json:"paused"`
	Reason   string `json:"reason,omitempty"`
	Inflight int    `json:"inflight"`
}

// CutoverOptions is the POST /admin/migration/imports/{id}/cutover body.
type CutoverOptions struct {
	DrainTimeoutSeconds int `json:"drain_timeout_s,omitempty"`
}

// Errors the surface answers with. They carry the class of refusal so the
// handler can choose 404/409/422 without re-deriving it.
var (
	ErrEmptyInventory      = errors.New("an import needs at least one item")
	ErrUnmapped            = errors.New("import item(s) have no mapping")
	ErrNotFound            = errors.New("import not found")
	ErrNotReady            = errors.New("the import cannot cut over in its current state")
	ErrCutoverRunning      = errors.New("a cutover of this import is already running")
	ErrMultiInstance       = errors.New("a cutover needs exactly one live instance")
	ErrDrainTimeout        = errors.New("in-flight work did not drain before the cutover deadline")
	ErrVerificationFailed  = errors.New("the cutover verification failed")
	ErrNotActive           = errors.New("only an active cutover can be rolled back")
	ErrInvalidDrainTimeout = errors.New("drain_timeout_s must be between 1 and 3600")
	ErrClaimsRunning       = errors.New("new dispatch is not paused")
	ErrReasonRequired      = errors.New("a reason is required")
)

// Fact types the lookup seams answer with. They are deliberately narrower than
// the owning services' views: the migration has no business reading a Secret
// value or an artifact body.

// EnvFact is one environment registry row.
type EnvFact struct {
	ID         string
	Phase      string
	Registered bool
	Verified   bool
}

// CLIFact is one CLI release definition's classification face.
type CLIFact struct {
	CLIID          string
	ServerID       string
	Kind           string
	Adapter        string
	CurrentVersion string
	Platforms      []string
	Versions       []string
}

// SecretFact is one Agent configuration revision.
type SecretFact struct {
	Revision  uint64
	SecretRef string
}

// RegistrationFact is what the new deployment's registration proves for one
// source: a synced generation, runtimes it registered, and agents actually
// bound to them.
type RegistrationFact struct {
	Synced        bool
	Generation    uint64
	Runtimes      int
	ManagedAgents int
	Detail        string
}

// EnvironmentLookup reads the environment registry.
type EnvironmentLookup interface {
	Get(ctx context.Context, id string) (EnvFact, bool, error)
	List(ctx context.Context) ([]EnvFact, error)
}

// CLILookup reads the CLI release registry.
type CLILookup interface {
	Get(ctx context.Context, cliID string) (CLIFact, bool, error)
	List(ctx context.Context) ([]CLIFact, error)
	// Verified answers the published digest of one exact version/platform.
	Verified(ctx context.Context, cliID, version, platform string) (string, bool, error)
}

// SecretLookup reads Agent configuration revisions.
type SecretLookup interface {
	Current(ctx context.Context, serverID, workspaceID, backend, profile string) (SecretFact, bool, error)
	List(ctx context.Context) ([]SecretSelection, error)
}

// CapabilityLookup answers the adapter trust table.
type CapabilityLookup interface {
	Trusted(ctx context.Context, adapter string) (trusted bool, reason string, err error)
}

// RegistrationLookup reads the catalog's registration and binding facts.
type RegistrationLookup interface {
	Registration(ctx context.Context, sourceID string) (RegistrationFact, error)
}

// ClaimControl is the claim dispatch gate the cutover flips. The
// implementation must refuse every new claim while paused and be shared by
// every claim loop of this instance.
type ClaimControl interface {
	PauseClaims(reason string)
	ResumeClaims()
	ClaimsPaused() (bool, string)
}

// carrierImagePattern accepts only a digest-pinned reference: a tag is not a
// verified carrier and a legacy image name is not the rsbx carrier
// (02-contracts.md V2-C08).
var carrierImagePattern = regexp.MustCompile(`^[^\s@]+@sha256:[0-9a-f]{64}$`)

func normalizePlatform(platform string) string {
	return strings.ToLower(strings.TrimSpace(platform))
}

func sortedKeys[V any](m map[string]V) []string {
	keys := make([]string, 0, len(m))
	for key := range m {
		keys = append(keys, key)
	}
	sort.Strings(keys)
	return keys
}

func auditAppend(record *Record, entry AuditEntry) {
	record.History = append(record.History, entry)
	if len(record.History) > auditRetention {
		record.History = append([]AuditEntry(nil), record.History[len(record.History)-auditRetention:]...)
	}
}

func stateAuditAppend(state *State, entry AuditEntry) {
	state.History = append(state.History, entry)
	if len(state.History) > auditRetention {
		state.History = append([]AuditEntry(nil), state.History[len(state.History)-auditRetention:]...)
	}
}

func describeItem(item Item, index int) string {
	name := strings.TrimSpace(item.Name)
	if name != "" {
		return name
	}
	switch item.Class {
	case ClassCarrier:
		return strings.TrimSpace(item.Image)
	case ClassEnvironment:
		return strings.TrimSpace(item.EnvironmentID)
	case ClassCLI:
		return strings.TrimSpace(item.CLIID) + "@" + strings.TrimSpace(item.Version) + "/" + strings.TrimSpace(item.Platform)
	case ClassSecret:
		return fmt.Sprintf("%s/%s/%s", strings.TrimSpace(item.ServerID), strings.TrimSpace(item.WorkspaceID), strings.TrimSpace(item.Backend))
	}
	return fmt.Sprintf("item %d", index+1)
}
