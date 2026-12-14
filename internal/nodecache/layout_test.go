package nodecache

import "testing"

// TestDomainKeySeparatesEveryIdentity__ChangingOneFieldChangesTheKey pins the
// partition contract: a change to any one of the three identities addresses a
// different domain, and the empty legacy server stays a distinct field.
func TestDomainKeySeparatesEveryIdentity__ChangingOneFieldChangesTheKey(t *testing.T) {
	base := DomainKey("env-1", "src-1", "ws-1")
	if !IsDomain(base) {
		t.Fatalf("DomainKey(%q) is not recognised as a domain", base)
	}
	for name, got := range map[string]string{
		"environment": DomainKey("env-2", "src-1", "ws-1"),
		"server":      DomainKey("env-1", "src-2", "ws-1"),
		"workspace":   DomainKey("env-1", "src-1", "ws-2"),
		"legacy":      DomainKey("env-1", "", "ws-1"),
	} {
		if got == base {
			t.Errorf("changing the %s identity kept the domain key %q", name, got)
		}
	}
}

// TestDomainKeyCannotBeForgedByAFieldValue pins the separator escaping: a
// value that spells another field's marker stays inside its own component, so
// two different triples can never name one directory.
func TestDomainKeyCannotBeForgedByAFieldValue(t *testing.T) {
	forgedEnv := DomainKey("env-1+workspace=ws-1", "src-1", "ws-1")
	plain := DomainKey("env-1", "src-1", "ws-1")
	if forgedEnv == plain {
		t.Fatalf("a field value forged the plain domain key %q", plain)
	}
	legacy := "c20ff019-2980-4936-8cb0-22d79d694e71"
	if IsDomain(legacy) {
		t.Errorf("legacy workspace id %q was classified as a domain", legacy)
	}
}
