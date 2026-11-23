package main

import (
	"bytes"
	"context"
	"encoding/json"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/tsic404/foreman/internal/agentconfig"
	"github.com/tsic404/foreman/internal/coordination"
	"github.com/tsic404/foreman/internal/discovery"
	"github.com/tsic404/foreman/internal/proxy"
	"github.com/tsic404/foreman/internal/registry"
)

// TestAdoptedDeclarationRestoresAdapterTrust pins the restart path: a replica
// that adopts the published declaration registers nothing (AC-77 不重新注册),
// so it never runs the cold-start bound probe that earns an adapter its trust.
// The discovery surface refuses an untrusted adapter, so without the restore a
// restart serves its runtimes while every discovery request for them answers
// unsupported.
func TestAdoptedDeclarationRestoresAdapterTrust(t *testing.T) {
	var registrations atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/api/daemon/register" {
			registrations.Add(1)
		}
		w.WriteHeader(http.StatusNotFound)
	}))
	defer server.Close()

	payload := []byte("#!/bin/sh\n" +
		"if [ \"$1\" = \"--version\" ]; then echo 'omp/1.0.0'; exit 0; fi\n" +
		"if [ \"$1\" = \"models\" ] && [ \"$2\" = \"ls\" ] && [ \"$3\" = \"--help\" ]; then echo '--json --no-extensions'; exit 0; fi\n" +
		"exit 1\n")

	client := startupTestClient(t, server.URL)
	clientSet, err := proxy.NewClientSet(client)
	if err != nil {
		t.Fatalf("NewClientSet: %v", err)
	}
	catalogService, err := startupTestCatalog(t, server.URL)
	if err != nil {
		t.Fatalf("catalog.New: %v", err)
	}
	releaseService := verifiedReleaseServiceVersion(t, "atlas", "omp", "1.0.0", payload, true)
	configService, err := agentconfig.New(agentconfig.Config{Store: agentconfig.NewMemoryStore()})
	if err != nil {
		t.Fatalf("agentconfig.New: %v", err)
	}
	var logs bytes.Buffer
	discoveryService, err := discovery.New(discovery.Config{
		Store: discovery.NewMemoryStore(),
		Adapters: []discovery.AdapterRegistration{{
			// No global probe binary: only the bound probe of the published
			// payload can trust this adapter, which is what a restart lacks.
			Adapter: discovery.NewOMPAdapter(""),
		}},
		Logger: slog.New(slog.NewTextHandler(&logs, nil)),
	})
	if err != nil {
		t.Fatalf("discovery.New: %v", err)
	}
	if _, err := discoveryService.VerifyAdapter(context.Background(), "omp"); err != nil {
		t.Fatalf("VerifyAdapter: %v", err)
	}
	if status := startupAdapterStatus(t, discoveryService, "omp"); status.Trusted {
		t.Fatalf("adapter is trusted before any published payload was probed: %+v", status)
	}

	// The shared state a previous instance published: the same registration
	// identity, which a restart adopts instead of registering again.
	store, _ := mainTenureStore(t)
	record, err := json.Marshal(proxy.DeclarationRecord{
		WorkspaceID: "ws-a", CLIVersion: "0.14.0",
		Runtimes: []registry.DiscoveredRuntime{{
			Name: "omp", Type: "omp", Version: "1.0.0", ProfileID: "primary",
		}},
		RuntimeIDs: map[string]string{registry.RuntimeIdentityKey("omp", "primary"): "rid-omp"},
	})
	if err != nil {
		t.Fatalf("marshal declaration: %v", err)
	}
	if err := store.PutDeclaration(context.Background(), client.ScopeKey(), record); err != nil {
		t.Fatalf("PutDeclaration: %v", err)
	}

	leader := coordination.New(store, "instance-restart", coordination.Config{
		LeaseTTL: 300 * time.Millisecond, TakeoverWindow: 100 * time.Millisecond,
		InstanceTTL: time.Second, TaskLockTTL: time.Second,
	})
	leaderCtx, stopLeader := context.WithCancel(context.Background())
	defer stopLeader()
	go func() { _ = leader.Run(leaderCtx) }()
	waitForMainTenure(t, leader, true)

	discoverer := newControlPlaneDiscovery(
		catalogService, releaseService, discoveryService, configService, clientSet,
		slog.New(slog.NewTextHandler(&logs, nil)), leader.Held,
	)
	out, failed, err := resolveStartupDeclarations(
		context.Background(), leader, store, discoverer, clientSet.All(), time.Second,
		slog.New(slog.NewTextHandler(&logs, nil)),
	)
	if err != nil {
		t.Fatalf("resolveStartupDeclarations: %v", err)
	}
	if len(failed) != 0 {
		t.Fatalf("failed sources = %v, want none", failed)
	}
	declaration, ok := out[client.ScopeKey()]
	if !ok || len(declaration.Runtimes) != 1 || declaration.Runtimes[0].Type != "omp" {
		t.Fatalf("declarations = %+v, want the adopted omp runtime", out)
	}

	if got := registrations.Load(); got != 0 {
		t.Fatalf("registrations = %d, want none: an adopted declaration is never re-registered (AC-77)", got)
	}
	if ids := client.RuntimeIDs(); len(ids) != 1 || ids[0] != "rid-omp" {
		t.Fatalf("runtime ids = %v, want the adopted rid-omp", ids)
	}
	after := startupAdapterStatus(t, discoveryService, "omp")
	if !after.Trusted {
		t.Fatalf("adapter = %+v after the restart, want trusted from the published artifact", after)
	}
	if line := logs.String(); !strings.Contains(line, `reason="verified published artifact 1.0.0"`) {
		t.Fatalf("logs do not report the published-artifact trust:\n%s", line)
	}
}

// TestAdoptedDeclarationLeavesAnUnpublishedAdapterUntrusted pins the evidence
// side: adoption trusts only the payload the release domain actually publishes,
// so a declared runtime whose release is gone stays untrusted instead of
// inheriting a verdict nobody earned.
func TestAdoptedDeclarationLeavesAnUnpublishedAdapterUntrusted(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		t.Error("an adopting startup must not register a runtime")
		w.WriteHeader(http.StatusInternalServerError)
	}))
	defer server.Close()

	client := startupTestClient(t, server.URL)
	clientSet, err := proxy.NewClientSet(client)
	if err != nil {
		t.Fatalf("NewClientSet: %v", err)
	}
	catalogService, err := startupTestCatalog(t, server.URL)
	if err != nil {
		t.Fatalf("catalog.New: %v", err)
	}
	// The verification record does not cover this release, so the release
	// domain has no verified published payload to probe.
	releaseService := verifiedReleaseServiceVersion(t, "atlas", "omp", "1.0.0", []byte("not-verified"), false)
	configService, err := agentconfig.New(agentconfig.Config{Store: agentconfig.NewMemoryStore()})
	if err != nil {
		t.Fatalf("agentconfig.New: %v", err)
	}
	discoveryService, err := discovery.New(discovery.Config{
		Store:    discovery.NewMemoryStore(),
		Adapters: []discovery.AdapterRegistration{{Adapter: discovery.NewOMPAdapter("")}},
		Logger:   slog.New(slog.NewTextHandler(&bytes.Buffer{}, nil)),
	})
	if err != nil {
		t.Fatalf("discovery.New: %v", err)
	}
	if _, err := discoveryService.VerifyAdapter(context.Background(), "omp"); err != nil {
		t.Fatalf("VerifyAdapter: %v", err)
	}

	store, _ := mainTenureStore(t)
	record, err := json.Marshal(proxy.DeclarationRecord{
		WorkspaceID: "ws-a", CLIVersion: "0.14.0",
		Runtimes:   []registry.DiscoveredRuntime{{Name: "omp", Type: "omp", Version: "1.0.0", ProfileID: "primary"}},
		RuntimeIDs: map[string]string{registry.RuntimeIdentityKey("omp", "primary"): "rid-omp"},
	})
	if err != nil {
		t.Fatalf("marshal declaration: %v", err)
	}
	if err := store.PutDeclaration(context.Background(), client.ScopeKey(), record); err != nil {
		t.Fatalf("PutDeclaration: %v", err)
	}

	leader := coordination.New(store, "instance-restart", coordination.Config{
		LeaseTTL: 300 * time.Millisecond, TakeoverWindow: 100 * time.Millisecond,
		InstanceTTL: time.Second, TaskLockTTL: time.Second,
	})
	leaderCtx, stopLeader := context.WithCancel(context.Background())
	defer stopLeader()
	go func() { _ = leader.Run(leaderCtx) }()
	waitForMainTenure(t, leader, true)

	discoverer := newControlPlaneDiscovery(
		catalogService, releaseService, discoveryService, configService, clientSet,
		slog.New(slog.NewTextHandler(&bytes.Buffer{}, nil)), leader.Held,
	)
	if _, _, err := resolveStartupDeclarations(
		context.Background(), leader, store, discoverer, clientSet.All(), time.Second,
		slog.New(slog.NewTextHandler(&bytes.Buffer{}, nil)),
	); err != nil {
		t.Fatalf("resolveStartupDeclarations: %v", err)
	}
	if status := startupAdapterStatus(t, discoveryService, "omp"); status.Trusted {
		t.Fatalf("adapter = %+v, want untrusted: no verified published payload backs the declared runtime", status)
	}
}
