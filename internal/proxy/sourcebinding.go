package proxy

import "sync"

// SourceBindings records the registered source a source-less (legacy)
// workspace identity is served by. Such an identity names its Multica server
// only through its server URL; the management face stores that server under a
// stable source id, and the claim path resolves the pair through the same
// catalog lookup the rules resolver uses. The binding keeps the resolved
// source for the runtime face: a Job token signed in that source must still
// reach the client whose configured scope keeps the historical empty source.
//
// A binding never moves after it is made: an attempt frozen under one source
// must not be answered by another source after a later registration edit.
type SourceBindings struct {
	mu          sync.RWMutex
	byWorkspace map[string]string
}

// NewSourceBindings returns an empty binding table.
func NewSourceBindings() *SourceBindings {
	return &SourceBindings{byWorkspace: make(map[string]string)}
}

// Bind records one workspace's registered source. The first source wins; the
// empty source id and the empty workspace id are not bindings.
func (b *SourceBindings) Bind(workspaceID, sourceID string) {
	if b == nil || workspaceID == "" || sourceID == "" {
		return
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	if _, bound := b.byWorkspace[workspaceID]; !bound {
		b.byWorkspace[workspaceID] = sourceID
	}
}

// Source answers the bound source of one workspace ("" when unbound).
func (b *SourceBindings) Source(workspaceID string) string {
	if b == nil || workspaceID == "" {
		return ""
	}
	b.mu.RLock()
	defer b.mu.RUnlock()
	return b.byWorkspace[workspaceID]
}
