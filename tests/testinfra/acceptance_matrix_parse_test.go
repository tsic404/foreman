// Parser cases for the census gate: the filename, header and design readers
// decide every verdict the gate issues, so their edges are pinned here rather
// than discovered by a silently degraded census.
package testinfra

import (
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"testing"
)

func TestCaseTCID(t *testing.T) {
	cases := []struct {
		name   string
		wantID string
		wantOK bool
	}{
		{"tc01_readiness_test.go", "TC01", true},
		{"tc_job_08_fixed_carrier_test.go", "TC-JOB-08", true},
		{"tc_auth_11_token_lifecycle_test.go", "TC-AUTH-11", true},
		{"tc_model_09_relay_test.go", "TC-MODEL-09", true},
		{"tc12_download_isolation_test.go", "TC12", true},
		{"tc09_cache_01_cluster.sh", "TC09", true},
		{"cache_reuse_cluster.sh", "TC09", true},
		{"cache_reuse_carrier_test.go", "TC09", true},
		{"cache_partition_fsck_cluster.sh", "TC11", true},
		{"cache_partition_carrier_test.go", "TC11", true},
		{"resume_claim_test.go", "TC06", true},
		{"payload_face_census_test.go", "TC07", true},
		{"session_plane_test.go", "TC-JOB-11", true},
		{"tc_job_09_download_test.go", "TC-JOB-09", true},
		{"uat-lib.sh", "", false},
		{"uat-recovery-01-cluster.sh", "", false},
		{"deploy_shared_state_probe_test.go", "", false},
		{"tc_short_test.go", "", false},
		{"tc_job_8_short_test.go", "", false},
		{"tc_job_008_long_test.go", "", false},
		{"misc_tc01_test.go", "", false},
		{"tc01_test.go.bak", "", false},
	}
	for _, tc := range cases {
		gotID, gotOK := caseTCID(tc.name)
		if gotID != tc.wantID || gotOK != tc.wantOK {
			t.Errorf("caseTCID(%q) = (%q, %v), want (%q, %v)", tc.name, gotID, gotOK, tc.wantID, tc.wantOK)
		}
	}
}

func TestLeadingTCTokens(t *testing.T) {
	cases := []struct {
		name    string
		content string
		want    []string
	}{
		{
			name:    "one declared number",
			content: "// TC01 covers the readiness face.\npackage acceptance\n",
			want:    []string{"TC01"},
		},
		{
			name:    "several declared numbers are reported for the gate to reject",
			content: "// TC-JOB-08 and TC-AUTH-11 share the window.\n// A second line may add TC09.\npackage acceptance\n",
			want:    []string{"TC-JOB-08", "TC-AUTH-11", "TC09"},
		},
		{
			name:    "a stale old number is still read",
			content: "// TC-tech-auth-01 covers the routing face.\npackage acceptance\n",
			want:    []string{"TC-tech-auth-01"},
		},
		{
			name:    "numbers outside the leading block do not count",
			content: "package acceptance\n\n// TC01 appears too late.\n",
			want:    nil,
		},
		{
			name:    "AC references are not TC numbers",
			content: "// Assembly evidence for V2-AC01 and V2-AC12.\npackage acceptance\n",
			want:    nil,
		},
		{
			name:    "a blank first line ends the block",
			content: "\n// TC01\npackage acceptance\n",
			want:    nil,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "case_test.go")
			if err := os.WriteFile(path, []byte(tc.content), 0o600); err != nil {
				t.Fatalf("write fixture: %v", err)
			}
			got, err := leadingTCTokens(path)
			if err != nil {
				t.Fatalf("leadingTCTokens: %v", err)
			}
			if !slices.Equal(got, tc.want) {
				t.Errorf("leadingTCTokens = %v, want %v", got, tc.want)
			}
		})
	}
}

func TestAcceptanceMatrixVerdict(t *testing.T) {
	cases := []struct {
		name        string
		observation acceptanceMatrixObservation
		want        acceptanceMatrixOutcome
	}{
		{"P0 without evidence blocks", acceptanceMatrixObservation{priority: "P0"}, outcomeBlocking},
		{"P1 without evidence is recorded", acceptanceMatrixObservation{priority: "P1"}, outcomeRecorded},
		{"P2 without evidence is recorded", acceptanceMatrixObservation{priority: "P2"}, outcomeRecorded},
		{"evidence clears a P0 entry", acceptanceMatrixObservation{hasEvidence: true, priority: "P0"}, outcomeClear},
		{"evidence clears a P2 entry", acceptanceMatrixObservation{hasEvidence: true, priority: "P2"}, outcomeClear},
		{"reverse drift blocks at any priority", acceptanceMatrixObservation{isReverse: true, priority: "P2"}, outcomeBlocking},
	}
	for _, tc := range cases {
		if got := acceptanceMatrixVerdict(tc.observation); got != tc.want {
			t.Errorf("%s: verdict = %v, want %v", tc.name, got, tc.want)
		}
	}
}

func TestAcceptanceMatrixRejectsOffAnchorCheckout(t *testing.T) {
	dir, err := acceptanceMatrixCloneBundle(t)
	if err != nil {
		t.Fatalf("clone the carried bundle: %v", err)
	}
	t.Setenv("FOREMAN_DESIGN_DIR", dir)
	if _, err := acceptanceMatrixDesignDir(t); err != nil {
		t.Fatalf("the pinned checkout was rejected: %v", err)
	}

	// Same tree, later revision: only the HEAD comparison tells them apart.
	commit := exec.Command("git", "-C", dir,
		"-c", "user.name=census", "-c", "user.email=census@example.invalid",
		"commit", "--quiet", "--allow-empty", "-m", "off-anchor snapshot")
	if out, err := commit.CombinedOutput(); err != nil {
		t.Fatalf("create the off-anchor revision: %v\n%s", err, out)
	}
	if _, err := acceptanceMatrixDesignDir(t); err == nil {
		t.Fatalf("a checkout whose HEAD moved past the pin was accepted: the census would judge another snapshot")
	}
}

func TestParseDesignMatrix(t *testing.T) {
	cases := []struct {
		name    string
		doc     string
		want    map[string]string
		wantErr bool
	}{
		{
			name: "entries carry affiliation and priority on one line",
			doc: "## 技术验收清点\n\n### TC01\n\n- 归属：V2-AC01；优先级 P0。\n\n" +
				"### TC-uat-deploy\n\n- 归属：V2-AC03、V2-AC13；优先级 P1。\n",
			want: map[string]string{"TC01": "P0", "TC-uat-deploy": "P1"},
		},
		{
			name:    "an entry without a declaration fails the shape",
			doc:     "### TC01\n\n- 前置：something\n",
			wantErr: true,
		},
		{
			name:    "an unknown priority fails the shape",
			doc:     "### TC01\n\n- 归属：V2-AC01；优先级 P3。\n",
			wantErr: true,
		},
		{
			name: "a repeated number fails instead of keeping the first",
			doc: "### TC01\n\n- 归属：V2-AC01；优先级 P0。\n\n" +
				"### TC01\n\n- 归属：V2-AC01；优先级 P2。\n",
			wantErr: true,
		},
		{
			name: "an entry with more than one declaration fails",
			doc: "### TC01\n\n- 归属：V2-AC01；优先级 P0。\n" +
				"- 归属：V2-AC02；优先级 P1。\n",
			wantErr: true,
		},
		{
			name: "a trailing note after the priority is allowed",
			doc:  "### TC-JOB-08\n\n- 归属：V2-AC19；优先级 P0；承接后端选择与注册/执行失败判据。\n",
			want: map[string]string{"TC-JOB-08": "P0"},
		},
		{
			name: "a heading that names a number in another shape fails",
			doc: "### TC01\n\n- 归属：V2-AC01；优先级 P0。\n\n" +
				"### TC02 的补充说明\n\n- 归属：V2-AC01；优先级 P0。\n",
			wantErr: true,
		},
		{
			name:    "a fourth-level case heading fails",
			doc:     "#### TC01\n\n- 归属：V2-AC01；优先级 P0。\n",
			wantErr: true,
		},
		{
			name: "a heading with a short number is not dropped",
			doc: "### TC01\n\n- 归属：V2-AC01；优先级 P0。\n\n" +
				"### TC-01\n\n- 归属：V2-AC01；优先级 P0。\n",
			wantErr: true,
		},
		{
			name: "a heading with a three-digit number is not dropped",
			doc: "### TC01\n\n- 归属：V2-AC01；优先级 P0。\n\n" +
				"### TC001\n\n- 归属：V2-AC01；优先级 P0。\n",
			wantErr: true,
		},
		{
			name: "a lower-case area segment is not a technical number",
			doc: "### TC01\n\n- 归属：V2-AC01；优先级 P0。\n\n" +
				"### TC-tech-auth-01\n\n- 归属：V2-AC01；优先级 P0。\n",
			wantErr: true,
		},
		{
			name: "the level-2 grouping heading is not a case",
			doc:  "## TC-tech：跨组件成功与故障\n\n### TC01\n\n- 归属：V2-AC01；优先级 P0。\n",
			want: map[string]string{"TC01": "P0"},
		},
		{
			name: "a deeper heading does not end the entry",
			doc:  "### TC01\n\n#### 说明\n\n- 归属：V2-AC01；优先级 P0。\n",
			want: map[string]string{"TC01": "P0"},
		},
		{
			name: "text outside any entry is ignored",
			doc:  "> intro quoting TC01\n\n- 归属：V2-AC01；优先级 P1。\n",
			want: map[string]string{},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got, order, _, err := parseDesignMatrix("acceptance.md", []byte(tc.doc))
			if tc.wantErr {
				if err == nil {
					t.Fatalf("parseDesignMatrix accepted a document the census cannot decide: %v", got)
				}
				return
			}
			if err != nil {
				t.Fatalf("parseDesignMatrix: %v", err)
			}
			if len(got) != len(tc.want) {
				t.Fatalf("parseDesignMatrix read %d entries, want %d: %v", len(got), len(tc.want), got)
			}
			for id, priority := range tc.want {
				entry, ok := got[id]
				if !ok {
					t.Errorf("parseDesignMatrix dropped %s", id)
					continue
				}
				if entry.priority != priority {
					t.Errorf("%s priority = %q, want %q", id, entry.priority, priority)
				}
			}
			if len(order) != len(got) {
				t.Errorf("order has %d entries, want one per entry: %v", len(order), order)
			}
		})
	}
}
