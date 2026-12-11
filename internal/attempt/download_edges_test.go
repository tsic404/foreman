package attempt

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func edgeCacheCLI(proxy string) CLI {
	return CLI{
		Kind: KindAgent, Backend: "codex", Version: "1.2.3", Platform: "linux/amd64",
		Digest:      "sha256:" + strings.Repeat("d", 64),
		DownloadURL: proxy + "/cli/agent",
	}
}

func TestProxyCacheValidate__RefusesUnsafePreparationInputs(t *testing.T) {
	proxy := "http://proxy.example.test:8080"
	for _, tc := range []struct {
		name   string
		mutate func(*ProxyCache, *CLI)
		stage  string
	}{
		{name: "relative proxy", mutate: func(c *ProxyCache, _ *CLI) { c.BaseURL = "proxy.example.test" }, stage: "proxy"},
		{name: "relative download", mutate: func(_ *ProxyCache, cli *CLI) { cli.DownloadURL = "/cli/agent" }, stage: "address"},
		{name: "foreign download", mutate: func(_ *ProxyCache, cli *CLI) { cli.DownloadURL = "http://elsewhere.example.test/cli" }, stage: "authorization"},
		{name: "bad digest", mutate: func(_ *ProxyCache, cli *CLI) { cli.Digest = "sha256:short" }, stage: "input"},
		{name: "missing directory", mutate: func(c *ProxyCache, _ *CLI) { c.Dir = "" }, stage: "prepare"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cache := &ProxyCache{BaseURL: proxy, Dir: t.TempDir(), MaxBytes: 1 << 20}
			cli := edgeCacheCLI(proxy)
			tc.mutate(cache, &cli)
			_, err := cache.Ensure(context.Background(), cli)
			var downloadErr *DownloadError
			if !errors.As(err, &downloadErr) {
				t.Fatalf("Ensure err = %v, want *DownloadError", err)
			}
			if downloadErr.Stage != tc.stage {
				t.Fatalf("stage = %q, want %q", downloadErr.Stage, tc.stage)
			}
			if downloadErr.Kind != KindAgent || downloadErr.Digest != cli.Digest {
				t.Fatalf("error = %+v, want the frozen CLI named", downloadErr)
			}
		})
	}
}

func TestSanitizeName__ReplacesEverythingOutsideThePortableSet(t *testing.T) {
	if got := sanitizeName("agent/../codex ü"); got != "agent_.._codex__" {
		t.Fatalf("sanitizeName = %q, want a portable file name", got)
	}
	if got := sanitizeName("agent.v2-rc_1"); got != "agent.v2-rc_1" {
		t.Fatalf("sanitizeName = %q, want the portable name kept", got)
	}
}

func TestProxyCacheFetch__ReportsAnUncreatableDirectory(t *testing.T) {
	root := t.TempDir()
	blocker := filepath.Join(root, "blocker")
	if err := os.WriteFile(blocker, []byte("x"), 0o600); err != nil {
		t.Fatalf("write the blocker: %v", err)
	}
	proxy := "http://proxy.example.test:8080"
	cache := &ProxyCache{BaseURL: proxy, Dir: filepath.Join(blocker, "cli"), MaxBytes: 1 << 20}
	_, err := cache.Ensure(context.Background(), edgeCacheCLI(proxy))
	var downloadErr *DownloadError
	if !errors.As(err, &downloadErr) || downloadErr.Stage != "prepare" {
		t.Fatalf("Ensure err = %v, want the directory preparation failure", err)
	}
	if !strings.Contains(downloadErr.Reason, "create the CLI directory") {
		t.Fatalf("reason = %q, want the directory failure", downloadErr.Reason)
	}
}

type failingReader struct {
	data []byte
	err  error
}

func (r *failingReader) Read(p []byte) (int, error) {
	if len(r.data) > 0 {
		n := copy(p, r.data)
		r.data = r.data[n:]
		return n, nil
	}
	return 0, r.err
}

func TestReadBounded__ReportsAnIncompleteStream(t *testing.T) {
	cache := &ProxyCache{MaxBytes: 1 << 20}
	cli := edgeCacheCLI("http://proxy.example.test:8080")
	_, err := readBounded(&failingReader{data: []byte("#!"), err: errors.New("connection reset")}, cli, cache)
	var downloadErr *DownloadError
	if !errors.As(err, &downloadErr) || downloadErr.Stage != "download" {
		t.Fatalf("readBounded err = %v, want the truncated-stream failure", err)
	}
	if !strings.Contains(downloadErr.Reason, "ended before it was complete") {
		t.Fatalf("reason = %q, want the incomplete stream named", downloadErr.Reason)
	}
}

func TestReadBounded__RefusesAnEmptyArtifact(t *testing.T) {
	cache := &ProxyCache{MaxBytes: 1 << 20}
	cli := edgeCacheCLI("http://proxy.example.test:8080")
	_, err := readBounded(strings.NewReader(""), cli, cache)
	var downloadErr *DownloadError
	if !errors.As(err, &downloadErr) || downloadErr.Stage != "verify" {
		t.Fatalf("readBounded err = %v, want the empty-artifact failure", err)
	}
	if !strings.Contains(downloadErr.Reason, "artifact is empty") {
		t.Fatalf("reason = %q, want the empty artifact named", downloadErr.Reason)
	}
}

func TestProxyCacheConsume__RefusesANegativeBudget(t *testing.T) {
	cache := &ProxyCache{MaxBytes: -1}
	cli := edgeCacheCLI("http://proxy.example.test:8080")
	err := cache.consume(cli, 1)
	var downloadErr *DownloadError
	if !errors.As(err, &downloadErr) || downloadErr.Stage != "budget" {
		t.Fatalf("consume err = %v, want the budget failure", err)
	}
	if !strings.Contains(downloadErr.Reason, "not a byte count") {
		t.Fatalf("reason = %q, want the invalid budget named", downloadErr.Reason)
	}
}

func TestWriteVerified__RefusesBytesWithoutAnExecutableEntry(t *testing.T) {
	cli := edgeCacheCLI("http://proxy.example.test:8080")
	err := writeVerified(filepath.Join(t.TempDir(), "agent"), []byte("plain bytes"), cli)
	var downloadErr *DownloadError
	if !errors.As(err, &downloadErr) || downloadErr.Stage != "verify" {
		t.Fatalf("writeVerified err = %v, want the executable-entry failure", err)
	}
}

func TestWriteVerified__ReportsAnUncreatableArtifactFile(t *testing.T) {
	cli := edgeCacheCLI("http://proxy.example.test:8080")
	path := filepath.Join(t.TempDir(), "absent", "agent")
	err := writeVerified(path, executableBody("codex"), cli)
	var downloadErr *DownloadError
	if !errors.As(err, &downloadErr) || downloadErr.Stage != "prepare" {
		t.Fatalf("writeVerified err = %v, want the create failure", err)
	}
	if !strings.Contains(downloadErr.Reason, "create the artifact file") {
		t.Fatalf("reason = %q, want the create failure named", downloadErr.Reason)
	}
}

func TestWriteVerified__ReportsAnUnpublishableArtifact(t *testing.T) {
	cli := edgeCacheCLI("http://proxy.example.test:8080")
	path := filepath.Join(t.TempDir(), "agent")
	if err := os.Mkdir(path, 0o755); err != nil {
		t.Fatalf("create the blocking directory: %v", err)
	}
	err := writeVerified(path, executableBody("codex"), cli)
	var downloadErr *DownloadError
	if !errors.As(err, &downloadErr) || downloadErr.Stage != "prepare" {
		t.Fatalf("writeVerified err = %v, want the publish failure", err)
	}
	if !strings.Contains(downloadErr.Reason, "publish the artifact") {
		t.Fatalf("reason = %q, want the publish failure named", downloadErr.Reason)
	}
}

func TestWriteVerified__PublishesAnExecutableFile(t *testing.T) {
	cli := edgeCacheCLI("http://proxy.example.test:8080")
	path := filepath.Join(t.TempDir(), "agent")
	body := executableBody("codex")
	if err := writeVerified(path, body, cli); err != nil {
		t.Fatalf("writeVerified = %v", err)
	}
	info, err := os.Stat(path)
	if err != nil {
		t.Fatalf("stat the artifact: %v", err)
	}
	if info.Mode().Perm()&0o111 == 0 {
		t.Fatalf("mode = %v, want the artifact executable", info.Mode())
	}
	got, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("read the artifact: %v", err)
	}
	if string(got) != string(body) {
		t.Fatalf("artifact = %q, want %q", got, body)
	}
}

func TestLooksExecutable__RecognizesELFAndScriptPayloads(t *testing.T) {
	for _, tc := range []struct {
		name string
		body []byte
		want bool
	}{
		{name: "elf", body: []byte("\x7fELFrest"), want: true},
		{name: "script", body: []byte("#!/bin/sh\n"), want: true},
		{name: "plain text", body: []byte("plain text"), want: false},
		{name: "too short", body: []byte("#"), want: false},
	} {
		if got := looksExecutable(tc.body); got != tc.want {
			t.Fatalf("%s: looksExecutable = %v, want %v", tc.name, got, tc.want)
		}
	}
}

func TestProxyCacheOnce__ReportsAnUnreachableProxyAsTransient(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {}))
	proxy := server.URL
	server.Close()

	cache := &ProxyCache{BaseURL: proxy, Dir: t.TempDir(), MaxBytes: 1 << 20}
	_, transient, err := cache.once(context.Background(), edgeCacheCLI(proxy))
	var downloadErr *DownloadError
	if !errors.As(err, &downloadErr) || downloadErr.Stage != "download" {
		t.Fatalf("once err = %v, want the unreachable-proxy failure", err)
	}
	if !transient {
		t.Fatal("an unreachable proxy was not classed as transient")
	}
}

func TestProxyCacheOnce__ClonesTheCallerClientWithoutMutatingIt(t *testing.T) {
	body := executableBody("codex")
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		_, _ = w.Write(body)
	}))
	defer server.Close()
	cli := edgeCacheCLI(server.URL)
	cli.Digest = frozenDigest(body)
	client := &http.Client{Timeout: 5_000_000_000}
	cache := &ProxyCache{BaseURL: server.URL, Dir: t.TempDir(), Client: client, MaxBytes: 1 << 20}

	got, transient, err := cache.once(context.Background(), cli)
	if err != nil || transient {
		t.Fatalf("once = %v transient=%v, want the fetched bytes", err, transient)
	}
	if string(got) != string(body) {
		t.Fatalf("once = %q, want the served artifact", got)
	}
	if client.CheckRedirect != nil {
		t.Fatal("the caller's HTTP client was mutated by the cache")
	}
}
