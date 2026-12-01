package gateway

import (
	"encoding/json"
	"testing"
)

func TestMergeModelResultsIsDisjointAndDeterministic(t *testing.T) {
	first := []byte(`{"status":"completed","supported":true,"fallback":false,` +
		`"models":[{"id":"m1","label":"M1","provider":"omp"},{"id":"m2","label":"M2","provider":"omp"}],` +
		`"unavailable_models":[{"id":"m3","label":"M3","reason":"old cli"}]}`)
	second := []byte(`{"status":"completed","supported":true,"fallback":false,` +
		`"models":[{"id":"m2","label":"M2 duplicate","provider":"omp"},{"id":"m3","label":"M3","provider":"omp"}],` +
		`"unavailable_models":[{"id":"m1","label":"M1","reason":"old cli"}]}`)
	merged := mergeModelResults([]json.RawMessage{first, second})
	var body struct {
		Status      string            `json:"status"`
		Supported   bool              `json:"supported"`
		Fallback    bool              `json:"fallback"`
		Models      []json.RawMessage `json:"models"`
		Unavailable []struct {
			ID string `json:"id"`
		} `json:"unavailable_models"`
	}
	if err := json.Unmarshal(merged, &body); err != nil {
		t.Fatalf("merged body: %v (%s)", err, merged)
	}
	if body.Status != "completed" || !body.Supported || body.Fallback {
		t.Fatalf("merged = %+v, want completed supported non-fallback", body)
	}
	ids := make([]string, 0, len(body.Models))
	for _, model := range body.Models {
		var meta struct {
			ID string `json:"id"`
		}
		if err := json.Unmarshal(model, &meta); err != nil {
			t.Fatalf("model: %v", err)
		}
		ids = append(ids, meta.ID)
	}
	if len(ids) != 3 || ids[0] != "m1" || ids[1] != "m2" || ids[2] != "m3" {
		t.Fatalf("model ids = %v, want the deduplicated union [m1 m2 m3]", ids)
	}
	// m1 and m3 are available on some backing daemon, so the advisory list
	// must not repeat them (the server renders models as selectable).
	if len(body.Unavailable) != 0 {
		t.Fatalf("unavailable = %+v, want the disjoint empty list", body.Unavailable)
	}
}

func TestMergeModelResultsFailureAndFallback(t *testing.T) {
	merged := mergeModelResults([]json.RawMessage{
		[]byte(`{"status":"failed","error":"discovery failed"}`),
		[]byte(`{"status":"completed","supported":false,"fallback":true,` +
			`"models":[{"id":"m1","provider":"omp"}]}`),
	})
	var body struct {
		Status    string `json:"status"`
		Supported bool   `json:"supported"`
		Fallback  bool   `json:"fallback"`
		Error     string `json:"error"`
	}
	if err := json.Unmarshal(merged, &body); err != nil {
		t.Fatalf("merged body: %v", err)
	}
	if body.Status != "completed" || body.Supported || !body.Fallback || body.Error != "" {
		t.Fatalf("merged = %+v, want completed/unsupported/fallback without error", body)
	}
}
