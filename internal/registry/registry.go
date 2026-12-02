package registry

import (
	"errors"
	"sort"
	"strings"
	"sync"
	"time"
)

// Errors returned by the registry.
var (
	// ErrDuplicateTask rejects a claim of a task already held live.
	ErrDuplicateTask = errors.New("task already registered")
	// ErrUnknownTask reports a lookup or transition on a task the registry
	// does not hold.
	ErrUnknownTask = errors.New("unknown task")
)

// Retention windows of the settled index and the affinity table.
const (
	doneRetention     = 24 * time.Hour
	affinityRetention = 7 * 24 * time.Hour
)

// settled is the retained record of a task that left the live table.
type settled struct {
	at        time.Time
	owner     string
	workspace string
	result    Result
}

// affinityEntry pins one (workspace, issue, agent) triple to a daemon.
type affinityEntry struct {
	daemonID string
	at       time.Time
}

// Registry is the process-local daemon table, task queue and affinity table.
type Registry struct {
	mu       sync.RWMutex
	daemons  map[string]Daemon
	tasks    map[string]TaskEntry
	done     map[string]settled
	affinity map[string]affinityEntry
	// runtimeWS is the workspace each upstream runtime id was registered
	// under. A scan over daemon rows is ambiguous: claims add their runtime ids
	// to the row they were resolved for, so the same id can appear under more
	// than one workspace and map order would decide which one a heartbeat or
	// report resolves to. The registration answer is the authority.
	runtimeWS map[string]string

	now func() time.Time
}

// Option customizes a Registry.
type Option func(*Registry)

// WithClock overrides the clock (tests).
func WithClock(now func() time.Time) Option {
	return func(r *Registry) { r.now = now }
}

// New returns an empty registry.
func New(opts ...Option) *Registry {
	r := &Registry{
		daemons:   map[string]Daemon{},
		tasks:     map[string]TaskEntry{},
		done:      map[string]settled{},
		affinity:  map[string]affinityEntry{},
		runtimeWS: map[string]string{},
		now:       time.Now,
	}
	for _, opt := range opts {
		opt(r)
	}
	return r
}

// Now returns the registry's clock.
func (r *Registry) Now() time.Time { return r.now() }

// ---- daemons ----

// PutDaemon inserts or replaces a daemon row and marks it online.
func (r *Registry) PutDaemon(d Daemon) {
	if d.ID == "" {
		return
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	prev, hasPrev := r.daemons[d.ID]
	if hasPrev && d.RegisteredAt.IsZero() {
		d.RegisteredAt = prev.RegisteredAt
	}
	if d.RegisteredAt.IsZero() {
		d.RegisteredAt = r.now()
	}
	d.LastSeen = r.now()
	d.Online = true
	d.Runtimes = normalizeRuntimes(d.Runtimes)
	if hasPrev && d.Models == nil && prev.Models != nil {
		// A re-registration without a model list keeps what discovery already
		// learned for the runtimes that survived.
		d.Models = copyModels(prev.Models)
	}
	if d.Models != nil {
		for runtimeID := range d.Models {
			if !containsString(d.Runtimes, runtimeID) {
				delete(d.Models, runtimeID)
			}
		}
	}
	if hasPrev && d.Capabilities == nil && prev.Capabilities != nil {
		d.Capabilities = append([]string(nil), prev.Capabilities...)
	}
	if hasPrev && d.Capacity == 0 {
		// A register body carries no concurrency; keep what the daemon's
		// claims taught us instead of dropping back to one slot.
		d.Capacity = prev.Capacity
	}
	d.Capabilities = normalizeRuntimes(d.Capabilities)
	r.daemons[d.ID] = d
	if d.WorkspaceID != "" {
		base := strings.TrimSuffix(d.ID, "@"+d.WorkspaceID)
		for _, runtimeID := range d.Runtimes {
			r.runtimeWS[runtimeID] = d.WorkspaceID
			// The same id may have been carried by a sibling row (a claim names
			// the runtimes it resolved for). Registration says which workspace
			// owns it, so take it off the others.
			for id, other := range r.daemons {
				if id == d.ID || other.WorkspaceID == d.WorkspaceID || !other.HoldsRuntime(runtimeID) {
					continue
				}
				if !strings.HasPrefix(id, base+"@") {
					continue
				}
				kept := other.Runtimes[:0]
				for _, rid := range other.Runtimes {
					if rid != runtimeID {
						kept = append(kept, rid)
					}
				}
				other.Runtimes = append([]string(nil), kept...)
				delete(other.Models, runtimeID)
				r.daemons[id] = other
			}
		}
	}
}

// TouchDaemon marks a daemon online and records the instant, creating the row
// when the request is the first thing Foreman sees after a restart.
func (r *Registry) TouchDaemon(id, workspaceID string, at time.Time) (Daemon, bool) {
	if id == "" {
		return Daemon{}, false
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	d, ok := r.daemons[id]
	if !ok {
		d = Daemon{ID: id, WorkspaceID: workspaceID, RegisteredAt: at}
	}
	if d.WorkspaceID == "" {
		d.WorkspaceID = workspaceID
	}
	d.Online = true
	d.LastSeen = at
	r.daemons[id] = d
	return copyDaemon(d), true
}

// SetDeclaredID records the daemon_id the daemon itself uses. It is the value
// rewritten to Foreman's identity on every forwarded request.
func (r *Registry) SetDeclaredID(id, declaredID string) {
	if id == "" || declaredID == "" {
		return
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	d, ok := r.daemons[id]
	if !ok {
		return
	}
	d.DeclaredID = declaredID
	r.daemons[id] = d
}

// SetDaemonCapabilities records the daemon's HTTP capability set.
func (r *Registry) SetDaemonCapabilities(id string, capabilities []string) {
	if id == "" || len(capabilities) == 0 {
		return
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	d, ok := r.daemons[id]
	if !ok {
		return
	}
	d.Capabilities = normalizeRuntimes(capabilities)
	r.daemons[id] = d
}

// CapabilitiesInWorkspace is the union of the online daemons' HTTP
// capabilities, sorted. It is what the claim advertises upstream.
func (r *Registry) CapabilitiesInWorkspace(workspaceID string) []string {
	r.mu.RLock()
	defer r.mu.RUnlock()
	seen := map[string]struct{}{}
	for _, d := range r.daemons {
		if !d.Online || (workspaceID != "" && d.WorkspaceID != workspaceID) {
			continue
		}
		for _, capability := range d.Capabilities {
			seen[capability] = struct{}{}
		}
	}
	out := make([]string, 0, len(seen))
	for capability := range seen {
		out = append(out, capability)
	}
	sort.Strings(out)
	return out
}

// SetDaemonModels records the model list a daemon reported for one runtime.
// A model result is also proof the daemon serves that runtime, so a result
// that arrives before the next registration still rebuilds the row.
func (r *Registry) SetDaemonModels(daemonID, runtimeID string, models []Model, at time.Time) {
	if daemonID == "" || runtimeID == "" {
		return
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	d, ok := r.daemons[daemonID]
	if !ok {
		d = Daemon{ID: daemonID, RegisteredAt: at}
	}
	if d.Models == nil {
		d.Models = map[string][]Model{}
	}
	d.Models[runtimeID] = append([]Model(nil), models...)
	if !containsString(d.Runtimes, runtimeID) {
		d.Runtimes = append(d.Runtimes, runtimeID)
		sort.Strings(d.Runtimes)
	}
	d.Online = true
	d.LastSeen = at
	r.daemons[daemonID] = d
}

// DaemonHoldsRuntime reports whether the daemon currently carries runtimeID.
// A model report is not evidence that a runtime a daemon explicitly
// deregistered came back; only a register/heartbeat is.
func (r *Registry) DaemonHoldsRuntime(daemonID, runtimeID string) bool {
	if daemonID == "" || runtimeID == "" {
		return false
	}
	r.mu.RLock()
	defer r.mu.RUnlock()
	d, ok := r.daemons[daemonID]
	return ok && containsString(d.Runtimes, runtimeID)
}

// SetDaemonModelsIfHeld updates a daemon's model list only when the daemon
// still carries the runtime. Unlike SetDaemonModels it never creates the row
// or adds the runtime, so a model report that crosses a deregister cannot
// resurrect the departed aggregate record.
func (r *Registry) SetDaemonModelsIfHeld(daemonID, runtimeID string, models []Model, at time.Time) bool {
	if daemonID == "" || runtimeID == "" {
		return false
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	d, ok := r.daemons[daemonID]
	if !ok || !containsString(d.Runtimes, runtimeID) {
		return false
	}
	if d.Models == nil {
		d.Models = map[string][]Model{}
	}
	d.Models[runtimeID] = append([]Model(nil), models...)
	d.Online = true
	d.LastSeen = at
	r.daemons[daemonID] = d
	return true
}

// DaemonSupportsModel answers whether a daemon's authoritative model list for
// runtimeID contains model. known is false when no authoritative list has been
// observed, in which case the caller must not constrain dispatch.
func (r *Registry) DaemonSupportsModel(daemonID, runtimeID, model string) (supported, known bool) {
	if model == "" || runtimeID == "" {
		return true, false
	}
	r.mu.RLock()
	defer r.mu.RUnlock()
	d, ok := r.daemons[daemonID]
	if !ok {
		return false, false
	}
	models := d.Models[runtimeID]
	authoritative := false
	for _, m := range models {
		if !m.Authoritative {
			continue
		}
		authoritative = true
		if modelMatches(m, model) {
			return true, true
		}
	}
	return false, authoritative
}

// RuntimeGroups aggregates the workspace's runtime rows: each upstream runtime
// id with its backing daemons and the union of the model lists they reported.
func (r *Registry) RuntimeGroups(workspaceID string) []RuntimeGroup {
	r.mu.RLock()
	defer r.mu.RUnlock()
	groups := map[string]*RuntimeGroup{}
	models := map[string]map[string]*ModelAvailability{}
	for _, d := range r.daemons {
		if workspaceID != "" && d.WorkspaceID != workspaceID {
			continue
		}
		for _, runtimeID := range d.Runtimes {
			g, ok := groups[runtimeID]
			if !ok {
				g = &RuntimeGroup{RuntimeID: runtimeID}
				groups[runtimeID] = g
				models[runtimeID] = map[string]*ModelAvailability{}
			}
			g.Daemons = append(g.Daemons, d.ID)
			if d.Online {
				g.Online = true
			}
			for _, m := range d.Models[runtimeID] {
				key := m.Provider + "\x00" + m.ID
				av, ok := models[runtimeID][key]
				if !ok {
					av = &ModelAvailability{ID: m.ID, Label: m.Label, Provider: m.Provider}
					models[runtimeID][key] = av
				}
				if av.Label == "" {
					av.Label = m.Label
				}
				if m.Authoritative {
					av.Authoritative = true
				}
				av.Daemons = append(av.Daemons, d.ID)
			}
		}
	}
	out := make([]RuntimeGroup, 0, len(groups))
	for runtimeID, g := range groups {
		sort.Strings(g.Daemons)
		g.Daemons = dedupeSorted(g.Daemons)
		for _, av := range models[runtimeID] {
			sort.Strings(av.Daemons)
			av.Daemons = dedupeSorted(av.Daemons)
			g.Models = append(g.Models, *av)
		}
		sort.Slice(g.Models, func(i, j int) bool {
			if g.Models[i].Provider != g.Models[j].Provider {
				return g.Models[i].Provider < g.Models[j].Provider
			}
			return g.Models[i].ID < g.Models[j].ID
		})
		out = append(out, *g)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].RuntimeID < out[j].RuntimeID })
	return out
}

// modelMatches compares an agent's model selector with one discovered model.
// Catalogs usually report the bare id while the agent may carry a
// provider-prefixed selector; both forms match.
func modelMatches(m Model, requested string) bool {
	if m.ID == requested {
		return true
	}
	if m.Provider != "" && strings.HasPrefix(requested, m.Provider+"/") {
		return m.ID == strings.TrimPrefix(requested, m.Provider+"/")
	}
	return false
}

// AddDaemonRuntime records one runtime the daemon demonstrated it serves
// (heartbeat or claim). It is how the registry rebuilds itself after a
// restart without waiting for a fresh registration.
func (r *Registry) AddDaemonRuntime(id, runtimeID string, at time.Time) {
	if id == "" || runtimeID == "" {
		return
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	d, ok := r.daemons[id]
	if !ok {
		d = Daemon{ID: id, RegisteredAt: at}
	}
	if d.WorkspaceID != "" {
		if mapped, known := r.runtimeWS[runtimeID]; known && mapped != d.WorkspaceID {
			// The id is registered under another workspace. Carrying it on this
			// row would name a foreign runtime upstream, and the server skips
			// such ids, leaving the claim permanently empty.
			return
		}
	}
	for _, have := range d.Runtimes {
		if have == runtimeID {
			d.Online = true
			d.LastSeen = at
			r.daemons[id] = d
			return
		}
	}
	d.Runtimes = append(d.Runtimes, runtimeID)
	sort.Strings(d.Runtimes)
	d.Online = true
	d.LastSeen = at
	r.daemons[id] = d
	if d.WorkspaceID != "" {
		if _, known := r.runtimeWS[runtimeID]; !known {
			// Claims name runtime ids for the row they were resolved for; only
			// the registration answer is allowed to establish the mapping.
			r.runtimeWS[runtimeID] = d.WorkspaceID
		}
	}
}

// RemoveDaemonRuntimes drops the named runtimes from a daemon and marks it
// offline when none remain. A daemon may deregister one runtime (a broken CLI
// or a disabled profile) while the rest of it keeps serving.
func (r *Registry) RemoveDaemonRuntimes(id string, runtimeIDs []string) (Daemon, bool) {
	if id == "" || len(runtimeIDs) == 0 {
		return Daemon{}, false
	}
	drop := make(map[string]struct{}, len(runtimeIDs))
	for _, rid := range runtimeIDs {
		drop[rid] = struct{}{}
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	d, ok := r.daemons[id]
	if !ok {
		return Daemon{}, false
	}
	kept := make([]string, 0, len(d.Runtimes))
	for _, rid := range d.Runtimes {
		if _, gone := drop[rid]; !gone {
			kept = append(kept, rid)
		}
	}
	for _, rid := range runtimeIDs {
		delete(d.Models, rid)
	}
	d.Runtimes = kept
	if len(kept) == 0 {
		d.Online = false
	}
	r.daemons[id] = d
	for _, rid := range runtimeIDs {
		stillHeld := false
		for _, other := range r.daemons {
			if other.HoldsRuntime(rid) {
				stillHeld = true
				break
			}
		}
		if !stillHeld {
			delete(r.runtimeWS, rid)
		}
	}
	return copyDaemon(d), true
}

// SetDaemonOffline marks one daemon offline.
func (r *Registry) SetDaemonOffline(id string) (Daemon, bool) {
	r.mu.Lock()
	defer r.mu.Unlock()
	d, ok := r.daemons[id]
	if !ok {
		return Daemon{}, false
	}
	d.Online = false
	r.daemons[id] = d
	return copyDaemon(d), true
}

// ExpireStale marks offline every daemon whose last contact is older than
// after, returning the rows it flipped.
func (r *Registry) ExpireStale(now time.Time, after time.Duration) []Daemon {
	if after <= 0 {
		return nil
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	var out []Daemon
	for id, d := range r.daemons {
		if !d.Online || d.LastSeen.IsZero() || now.Sub(d.LastSeen) <= after {
			continue
		}
		d.Online = false
		r.daemons[id] = d
		out = append(out, copyDaemon(d))
	}
	sort.Slice(out, func(i, j int) bool { return out[i].ID < out[j].ID })
	return out
}

// Daemon returns one daemon row.
func (r *Registry) Daemon(id string) (Daemon, bool) {
	r.mu.RLock()
	defer r.mu.RUnlock()
	d, ok := r.daemons[id]
	return copyDaemon(d), ok
}

// Daemons returns every known daemon in registration order.
func (r *Registry) Daemons() []Daemon {
	r.mu.RLock()
	defer r.mu.RUnlock()
	out := make([]Daemon, 0, len(r.daemons))
	for _, d := range r.daemons {
		out = append(out, copyDaemon(d))
	}
	sortDaemons(out)
	return out
}

// DaemonsInWorkspace returns a workspace's daemons in registration order.
func (r *Registry) DaemonsInWorkspace(workspaceID string) []Daemon {
	r.mu.RLock()
	defer r.mu.RUnlock()
	out := make([]Daemon, 0, len(r.daemons))
	for _, d := range r.daemons {
		if workspaceID != "" && d.WorkspaceID != workspaceID {
			continue
		}
		out = append(out, copyDaemon(d))
	}
	sortDaemons(out)
	return out
}

// DaemonsWithFreeSlots returns the online daemons of a workspace that can take
// another task, in registration order.
func (r *Registry) DaemonsWithFreeSlots(workspaceID string) []Daemon {
	r.mu.RLock()
	defer r.mu.RUnlock()
	load := r.loadLocked()
	out := make([]Daemon, 0, len(r.daemons))
	for _, d := range r.daemons {
		if !d.Online || len(d.Runtimes) == 0 || load[d.ID] >= d.Slots() {
			continue
		}
		if workspaceID != "" && d.WorkspaceID != workspaceID {
			continue
		}
		out = append(out, copyDaemon(d))
	}
	sortDaemons(out)
	return out
}

// ObserveDaemonCapacity learns a daemon's concurrency from the max_tasks it
// asks for on a claim. The daemon names its free slots, so the observed number
// is a lower bound on the concurrency and the estimate only grows; a daemon
// running work asks for fewer and must not shrink the limit it stated while
// idle. A daemon that only ever asks for one keeps one slot.
func (r *Registry) ObserveDaemonCapacity(id string, maxTasks int) {
	if id == "" || maxTasks <= 0 {
		return
	}
	// The claimed limit is a lower bound on nothing but the daemon's own
	// slots; the pinned daemon declares 20. Bound it so a bogus value cannot
	// inflate the upstream claim's max_tasks and the capacity arithmetic.
	if maxTasks > maxObservedCapacity {
		maxTasks = maxObservedCapacity
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	d, ok := r.daemons[id]
	if !ok || maxTasks <= d.Capacity {
		return
	}
	d.Capacity = maxTasks
	r.daemons[id] = d
}

// maxObservedCapacity bounds the concurrency learned from a claim; a daemon
// declaring more is clamped. The pinned daemon declares 20.
const maxObservedCapacity = 1024

// FreeSlots is the daemon's capacity minus the tasks assigned to it.
func (r *Registry) FreeSlots(daemonID string) int {
	r.mu.RLock()
	defer r.mu.RUnlock()
	d, ok := r.daemons[daemonID]
	if !ok {
		return 0
	}
	return d.Slots() - r.loadLocked()[daemonID]
}

// loadLocked counts the assigned tasks per daemon. The caller holds the lock.
func (r *Registry) loadLocked() map[string]int {
	load := make(map[string]int, len(r.daemons))
	for _, e := range r.tasks {
		if e.Assigned() && e.DaemonID != "" {
			load[e.DaemonID]++
		}
	}
	return load
}

// RuntimeWorkspace resolves a runtime id to the workspace that registered it.
// A runtime id is unique upstream, so the first row that holds it is the
// workspace whose upstream identity a forwarded request must use.
func (r *Registry) RuntimeWorkspace(runtimeID string) (string, bool) {
	if runtimeID == "" {
		return "", false
	}
	r.mu.RLock()
	defer r.mu.RUnlock()
	workspaceID, ok := r.runtimeWS[runtimeID]
	return workspaceID, ok
}

// OnlineBackersOfRuntime returns the online daemons that still hold runtimeID.
// It is the aggregate's liveness answer: the upstream runtime row may go
// offline only when this set is empty.
func (r *Registry) OnlineBackersOfRuntime(runtimeID string) []string {
	r.mu.RLock()
	defer r.mu.RUnlock()
	out := make([]string, 0, len(r.daemons))
	for _, d := range r.daemons {
		if d.Online && d.HoldsRuntime(runtimeID) {
			out = append(out, d.ID)
		}
	}
	sort.Strings(out)
	return out
}

// RuntimeIDsInWorkspace is the union of the workspace's daemons' runtimes,
// restricted to online daemons when onlineOnly is set.
func (r *Registry) RuntimeIDsInWorkspace(workspaceID string, onlineOnly bool) []string {
	r.mu.RLock()
	defer r.mu.RUnlock()
	seen := map[string]struct{}{}
	for _, d := range r.daemons {
		if workspaceID != "" && d.WorkspaceID != workspaceID {
			continue
		}
		if onlineOnly && !d.Online {
			continue
		}
		for _, id := range d.Runtimes {
			seen[id] = struct{}{}
		}
	}
	out := make([]string, 0, len(seen))
	for id := range seen {
		out = append(out, id)
	}
	sort.Strings(out)
	return out
}

// ---- tasks ----

// PutClaim inserts a claimed task in the pending queue. A live duplicate is
// ErrDuplicateTask; the dispatcher checks the settled index before calling.
func (r *Registry) PutClaim(e TaskEntry) error {
	if e.TaskID == "" {
		return errors.New("task id is required")
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if _, ok := r.tasks[e.TaskID]; ok {
		return ErrDuplicateTask
	}
	e.DaemonID = ""
	e.State = StatePending
	if e.ClaimedAt.IsZero() {
		e.ClaimedAt = r.now()
	}
	e.Payload = append([]byte(nil), e.Payload...)
	delete(r.done, e.TaskID)
	r.tasks[e.TaskID] = e
	return nil
}

// Get returns one live task.
func (r *Registry) Get(taskID string) (TaskEntry, bool) {
	r.mu.RLock()
	defer r.mu.RUnlock()
	e, ok := r.tasks[taskID]
	return e, ok
}

// GetInWorkspace returns a live row, applying the workspace partition.
func (r *Registry) GetInWorkspace(workspaceID, taskID string) (TaskEntry, bool) {
	r.mu.RLock()
	defer r.mu.RUnlock()
	e, ok := r.tasks[taskID]
	if !ok || (workspaceID != "" && e.WorkspaceID != workspaceID) {
		return TaskEntry{}, false
	}
	return e, true
}

// List returns every live task ordered by claim instant.
func (r *Registry) List() []TaskEntry {
	r.mu.RLock()
	defer r.mu.RUnlock()
	out := make([]TaskEntry, 0, len(r.tasks))
	for _, e := range r.tasks {
		out = append(out, e)
	}
	sortTasks(out)
	return out
}

// ListInWorkspace lists a workspace's live tasks ("" = every task).
func (r *Registry) ListInWorkspace(workspaceID string) []TaskEntry {
	r.mu.RLock()
	defer r.mu.RUnlock()
	out := make([]TaskEntry, 0, len(r.tasks))
	for _, e := range r.tasks {
		if workspaceID != "" && e.WorkspaceID != workspaceID {
			continue
		}
		out = append(out, e)
	}
	sortTasks(out)
	return out
}

// PendingInWorkspace returns the unassigned queue in claim order.
func (r *Registry) PendingInWorkspace(workspaceID string) []TaskEntry {
	r.mu.RLock()
	defer r.mu.RUnlock()
	var out []TaskEntry
	for _, e := range r.tasks {
		if e.State != StatePending || e.DaemonID != "" {
			continue
		}
		if workspaceID != "" && e.WorkspaceID != workspaceID {
			continue
		}
		out = append(out, e)
	}
	sortTasks(out)
	return out
}

// PendingCount counts the unassigned queue of a workspace.
func (r *Registry) PendingCount(workspaceID string) int {
	r.mu.RLock()
	defer r.mu.RUnlock()
	n := 0
	for _, e := range r.tasks {
		if e.State == StatePending && e.DaemonID == "" &&
			(workspaceID == "" || e.WorkspaceID == workspaceID) {
			n++
		}
	}
	return n
}

// Assign hands a pending task to a daemon.
func (r *Registry) Assign(taskID, daemonID string, at time.Time) (TaskEntry, bool) {
	r.mu.Lock()
	defer r.mu.Unlock()
	e, ok := r.tasks[taskID]
	if !ok || e.State != StatePending || e.DaemonID != "" {
		return TaskEntry{}, false
	}
	e.DaemonID = daemonID
	e.State = StateAssigned
	e.AssignedAt = at
	e.WaitingLocalDir = false
	r.tasks[taskID] = e
	return e, true
}

// ReleaseUnstarted returns an assigned-but-unstarted task to the queue. It
// only acts on the assignment the caller observed (expectedAssigned): a task
// that was released and handed to another daemon in the meantime keeps its new
// binding.
func (r *Registry) ReleaseUnstarted(taskID string, expectedAssigned time.Time) bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	e, ok := r.tasks[taskID]
	if !ok || e.State != StateAssigned || !e.StartedAt.IsZero() || !e.AssignedAt.Equal(expectedAssigned) {
		return false
	}
	e.DaemonID = ""
	e.State = StatePending
	e.AssignedAt = time.Time{}
	e.WaitingLocalDir = false
	r.tasks[taskID] = e
	return true
}

// MarkWaitingLocalDir records a forwarded wait-local-directory report.
func (r *Registry) MarkWaitingLocalDir(taskID string) bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	e, ok := r.tasks[taskID]
	if !ok || e.IsTerminal() {
		return false
	}
	e.WaitingLocalDir = true
	r.tasks[taskID] = e
	return true
}

// MarkStarted records an observed start report.
func (r *Registry) MarkStarted(taskID, daemonID string, at time.Time) (TaskEntry, bool) {
	r.mu.Lock()
	defer r.mu.Unlock()
	e, ok := r.tasks[taskID]
	if !ok || e.IsTerminal() {
		return TaskEntry{}, false
	}
	if e.DaemonID != "" && daemonID != "" && e.DaemonID != daemonID {
		// Another daemon holds the task now: a late start from the daemon that
		// lost it must not steal the row.
		return TaskEntry{}, false
	}
	if e.DaemonID == "" && daemonID != "" {
		// The assignment timed out and the task returned to the queue before
		// the start report arrived. The run is real, so bind it again instead
		// of leaving a running row no daemon owns — that row is never leased,
		// never released and never delivered again.
		e.DaemonID = daemonID
		e.AssignedAt = at
	}
	e.State = StateRunning
	if e.StartedAt.IsZero() {
		e.StartedAt = at
	}
	r.tasks[taskID] = e
	return e, true
}

// MarkTerminal records an observed terminal report. The live row leaves the
// table; the settled index keeps it for duplicate suppression and ops reads.
func (r *Registry) MarkTerminal(taskID string, result Result, at time.Time) (TaskEntry, bool, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	e, ok := r.tasks[taskID]
	if !ok {
		return TaskEntry{}, false, ErrUnknownTask
	}
	if e.IsTerminal() {
		return e, false, nil
	}
	e.State = StateTerminal
	e.Result = result
	e.CompletedAt = at
	r.noteSettledLocked(e)
	delete(r.tasks, taskID)
	return e, true, nil
}

// OfflineTasks releases a daemon's work when it goes away. An unstarted task
// returns to the pending queue; a running task is dropped locally (the work
// died with the daemon) and remembered as settled so a re-claim of the same id
// cannot run it twice.
func (r *Registry) OfflineTasks(daemonID string) (requeued, dropped []string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.releaseTasksLocked(func(e TaskEntry) bool { return e.DaemonID == daemonID })
}

// OfflineTasksForRuntime releases only the daemon's work bound to one runtime,
// used when a daemon deregisters a single runtime and keeps the others.
func (r *Registry) OfflineTasksForRuntime(daemonID, runtimeID string) (requeued, dropped []string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.releaseTasksLocked(func(e TaskEntry) bool {
		return e.DaemonID == daemonID && e.RuntimeID == runtimeID
	})
}

// releaseTasksLocked applies the requeue-or-drop rule to the tasks matched by
// match. Unstarted work returns to the queue; started work died with the
// runtime and is remembered as settled without a verdict.
func (r *Registry) releaseTasksLocked(match func(TaskEntry) bool) (requeued, dropped []string) {
	for id, e := range r.tasks {
		if e.IsTerminal() || !match(e) {
			continue
		}
		if e.StartedAt.IsZero() {
			e.DaemonID = ""
			e.State = StatePending
			e.AssignedAt = time.Time{}
			e.WaitingLocalDir = false
			r.tasks[id] = e
			requeued = append(requeued, id)
			continue
		}
		e.State = StateTerminal
		e.CompletedAt = r.now()
		r.noteSettledLocked(e)
		delete(r.tasks, id)
		dropped = append(dropped, id)
	}
	sort.Strings(requeued)
	sort.Strings(dropped)
	return requeued, dropped
}

// SetLeaseKeepUntil records the prepare-lease window projected for ops.
func (r *Registry) SetLeaseKeepUntil(taskID string, until time.Time) {
	r.mu.Lock()
	defer r.mu.Unlock()
	e, ok := r.tasks[taskID]
	if !ok {
		return
	}
	e.LeaseKeepUntil = until
	r.tasks[taskID] = e
}

// Release drops a live row without a verdict. It is the rejected-terminal-report
// path: the daemon is done with the task, but the upstream did not settle it,
// so a later re-claim of the same id must be allowed to run it again.
func (r *Registry) Release(taskID string) bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	if _, ok := r.tasks[taskID]; !ok {
		return false
	}
	delete(r.tasks, taskID)
	return true
}

// Forget drops a task whose server record vanished.
func (r *Registry) Forget(taskID string) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	e, ok := r.tasks[taskID]
	if !ok {
		return ErrUnknownTask
	}
	e.State = StateTerminal
	e.CompletedAt = r.now()
	r.noteSettledLocked(e)
	delete(r.tasks, taskID)
	return nil
}

// Inflight counts live tasks.
func (r *Registry) Inflight() int {
	r.mu.RLock()
	defer r.mu.RUnlock()
	return len(r.tasks)
}

// IsDone reports whether a task id settled inside the retention window.
func (r *Registry) IsDone(workspaceID, taskID string) bool {
	r.mu.RLock()
	defer r.mu.RUnlock()
	rec, ok := r.done[taskID]
	if !ok {
		return false
	}
	if workspaceID != "" && rec.workspace != "" && rec.workspace != workspaceID {
		return false
	}
	return r.now().Sub(rec.at) < doneRetention
}

// SettledInWorkspace returns the retained record of a settled task.
func (r *Registry) SettledInWorkspace(workspaceID, taskID string) (TaskEntry, bool) {
	r.mu.RLock()
	defer r.mu.RUnlock()
	rec, ok := r.done[taskID]
	if !ok {
		return TaskEntry{}, false
	}
	if workspaceID != "" && rec.workspace != "" && rec.workspace != workspaceID {
		return TaskEntry{}, false
	}
	return TaskEntry{
		TaskID:      taskID,
		WorkspaceID: rec.workspace,
		DaemonID:    rec.owner,
		State:       StateTerminal,
		Result:      rec.result,
		CompletedAt: rec.at,
	}, true
}

// OwnerOf reports which daemon held a task, live or settled.
func (r *Registry) OwnerOf(taskID string) string {
	r.mu.RLock()
	defer r.mu.RUnlock()
	if e, ok := r.tasks[taskID]; ok {
		return e.DaemonID
	}
	return r.done[taskID].owner
}

// ---- affinity ----

// AffinityKey is the issue-scoped key: (workspace, issue, agent). A chat task
// has no issue_id, so it has no issue key; AffinityKeyFor covers it.
func AffinityKey(workspaceID, issueID, agentID string) string {
	return AffinityKeyFor(workspaceID, issueID, "", agentID)
}

// AffinityKeyFor is the task affinity key. Issue tasks pin by (workspace,
// issue, agent); chat tasks have no issue and pin by (workspace, chat session,
// agent), so separate conversations with the same agent do not share a daemon.
// A task with neither identity has no affinity.
func AffinityKeyFor(workspaceID, issueID, chatSessionID, agentID string) string {
	if agentID == "" {
		return ""
	}
	switch {
	case issueID != "":
		return workspaceID + "\x00issue\x00" + issueID + "\x00" + agentID
	case chatSessionID != "":
		return workspaceID + "\x00chat\x00" + chatSessionID + "\x00" + agentID
	default:
		return ""
	}
}

// Affinity returns the daemon pinned to key, or "".
func (r *Registry) Affinity(key string) string {
	if key == "" {
		return ""
	}
	r.mu.RLock()
	defer r.mu.RUnlock()
	return r.affinity[key].daemonID
}

// SetAffinity pins key to daemonID.
func (r *Registry) SetAffinity(key, daemonID string, at time.Time) {
	if key == "" || daemonID == "" {
		return
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	r.affinity[key] = affinityEntry{daemonID: daemonID, at: at}
}

// PruneAffinity drops entries older than the affinity retention window.
func (r *Registry) PruneAffinity(now time.Time) {
	r.mu.Lock()
	defer r.mu.Unlock()
	for key, a := range r.affinity {
		if now.Sub(a.at) >= affinityRetention {
			delete(r.affinity, key)
		}
	}
}

// ---- internal ----

func (r *Registry) noteSettledLocked(e TaskEntry) {
	at := e.CompletedAt
	if at.IsZero() {
		at = r.now()
	}
	r.done[e.TaskID] = settled{
		at: at, owner: e.DaemonID, workspace: e.WorkspaceID, result: e.Result,
	}
	now := r.now()
	for id, rec := range r.done {
		if now.Sub(rec.at) >= doneRetention {
			delete(r.done, id)
		}
	}
}

func normalizeRuntimes(in []string) []string {
	seen := make(map[string]struct{}, len(in))
	out := make([]string, 0, len(in))
	for _, id := range in {
		if id == "" {
			continue
		}
		if _, ok := seen[id]; ok {
			continue
		}
		seen[id] = struct{}{}
		out = append(out, id)
	}
	sort.Strings(out)
	return out
}

func copyDaemon(d Daemon) Daemon {
	d.Runtimes = append([]string(nil), d.Runtimes...)
	d.Models = copyModels(d.Models)
	d.Capabilities = append([]string(nil), d.Capabilities...)
	return d
}

func copyModels(in map[string][]Model) map[string][]Model {
	if in == nil {
		return nil
	}
	out := make(map[string][]Model, len(in))
	for runtimeID, models := range in {
		out[runtimeID] = append([]Model(nil), models...)
	}
	return out
}

func containsString(list []string, want string) bool {
	for _, v := range list {
		if v == want {
			return true
		}
	}
	return false
}

func dedupeSorted(list []string) []string {
	if len(list) < 2 {
		return list
	}
	out := list[:1]
	for _, v := range list[1:] {
		if v != out[len(out)-1] {
			out = append(out, v)
		}
	}
	return out
}

func sortDaemons(out []Daemon) {
	sort.Slice(out, func(i, j int) bool {
		if out[i].RegisteredAt.Equal(out[j].RegisteredAt) {
			return out[i].ID < out[j].ID
		}
		return out[i].RegisteredAt.Before(out[j].RegisteredAt)
	})
}

func sortTasks(out []TaskEntry) {
	sort.Slice(out, func(i, j int) bool {
		if out[i].ClaimedAt.Equal(out[j].ClaimedAt) {
			return out[i].TaskID < out[j].TaskID
		}
		return out[i].ClaimedAt.Before(out[j].ClaimedAt)
	})
}
