package catalog_test

import (
	"context"
	"testing"
	"time"

	"github.com/tsic404/foreman/internal/catalog"
	"github.com/tsic404/foreman/internal/catalog/catalogtest"
)

// TestAutomaticSync__RunsOnlyDueSources proves the loop's clock rule: a source
// that opted in syncs when due, stays untouched before its next attempt, and
// an opted-out source never runs.
func TestAutomaticSync__RunsOnlyDueSources(t *testing.T) {
	upstream := seededUpstream()
	service, clock := newService(t, upstream, true)
	register(t, service, "harbor", false)
	register(t, service, "idle", true)
	ctx := context.Background()

	service.SyncDue(ctx)
	for _, id := range []catalog.ServerID{"atlas", "idle"} {
		directory, err := service.Directory(ctx, id, "", catalog.Grant{})
		if err != nil {
			t.Fatalf("Directory %s: %v", id, err)
		}
		if directory.Generation != 1 {
			t.Fatalf("%s generation = %d, want the due sync", id, directory.Generation)
		}
	}
	harbor, err := service.Directory(ctx, "harbor", "", catalog.Grant{})
	if err != nil {
		t.Fatalf("harbor Directory: %v", err)
	}
	if harbor.Generation != 0 {
		t.Fatalf("harbor generation = %d, want an opted-out source untouched", harbor.Generation)
	}

	// The same instant is before every next attempt: nothing runs twice.
	service.SyncDue(ctx)
	for _, id := range []catalog.ServerID{"atlas", "idle"} {
		directory, err := service.Directory(ctx, id, "", catalog.Grant{})
		if err != nil {
			t.Fatalf("Directory %s: %v", id, err)
		}
		if directory.Generation != 1 {
			t.Fatalf("%s generation = %d, want no second attempt before its period", id, directory.Generation)
		}
	}

	clock.Advance(61 * time.Second)
	service.SyncDue(ctx)
	for _, id := range []catalog.ServerID{"atlas", "idle"} {
		directory, err := service.Directory(ctx, id, "", catalog.Grant{})
		if err != nil {
			t.Fatalf("Directory %s: %v", id, err)
		}
		if directory.Generation != 2 {
			t.Fatalf("%s generation = %d, want the second due attempt", id, directory.Generation)
		}
	}
}

// TestSyncFailureBacksOffWithTheRetryBudget drives nextSyncAt through its
// normal cadence, its doubling backoff and the one-day cap.
func TestSyncFailure__BacksOffWithTheRetryBudget(t *testing.T) {
	upstream := seededUpstream()
	clock := &fixedClock{now: timeAt()}
	service, err := catalog.New(catalog.Config{
		Upstream:    upstream,
		Credentials: catalogtest.Credentials{},
		Clock:       clock.Now,
	})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	autoSync := true
	period := int(catalog.MinSyncPeriod.Seconds())
	retry := 1
	if _, err := service.Register(context.Background(), catalog.Registration{
		ServerID: "atlas", URL: "https://atlas.example.test", CredentialRef: "atlas-credential",
		AutoSync: &autoSync, SyncPeriodSeconds: &period, RetryBudget: &retry,
	}, "test"); err != nil {
		t.Fatalf("Register: %v", err)
	}
	upstream.ListErr = &catalog.UpstreamError{Op: "list workspaces", Kind: catalog.UpstreamTransient, Message: "connection refused"}

	syncOnce := func() (int, time.Time) {
		t.Helper()
		if _, err := service.Sync(context.Background(), "atlas"); err == nil {
			t.Fatal("Sync answered success for an unreachable source")
		}
		view, ok, err := service.Get(context.Background(), "atlas")
		if err != nil || !ok {
			t.Fatalf("Get: ok=%v err=%v", ok, err)
		}
		stamped, err := time.Parse(time.RFC3339, view.NextSyncAt)
		if err != nil {
			t.Fatalf("next sync time %q: %v", view.NextSyncAt, err)
		}
		return view.FailureCount, stamped
	}

	failures, next := syncOnce()
	if failures != 1 || !next.Equal(clock.now.Add(catalog.MinSyncPeriod)) {
		t.Fatalf("first retry = %d/%v, want the normal period %v", failures, next, clock.now.Add(catalog.MinSyncPeriod))
	}
	failures, next = syncOnce()
	if failures != 2 || !next.Equal(clock.now.Add(2*catalog.MinSyncPeriod)) {
		t.Fatalf("second retry = %d/%v, want one doubling", failures, next)
	}
	failures, next = syncOnce()
	if failures != 3 || !next.Equal(clock.now.Add(4*catalog.MinSyncPeriod)) {
		t.Fatalf("third retry = %d/%v, want two doublings", failures, next)
	}
	for range 16 {
		failures, next = syncOnce()
	}
	if failures != 19 || !next.Equal(clock.now.Add(24*time.Hour)) {
		t.Fatalf("spent budget = %d/%v, want the one-day cap", failures, next)
	}

}

// TestRunStopsWhenTheContextEnds covers both loop exits: a cancelled context
// returns without touching a source, and a live loop syncs a due source.
func TestRun__StopsWhenTheContextEnds(t *testing.T) {
	upstream := seededUpstream()
	clock := &fixedClock{now: timeAt()}
	service, err := catalog.New(catalog.Config{
		Upstream:     upstream,
		Credentials:  catalogtest.Credentials{},
		Clock:        clock.Now,
		TickInterval: time.Millisecond,
	})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	autoSync := true
	period := int(catalog.MinSyncPeriod.Seconds())
	if _, err := service.Register(context.Background(), catalog.Registration{
		ServerID: "atlas", URL: "https://atlas.example.test", CredentialRef: "atlas-credential",
		AutoSync: &autoSync, SyncPeriodSeconds: &period,
	}, "test"); err != nil {
		t.Fatalf("Register: %v", err)
	}

	cancelled, cancel := context.WithCancel(context.Background())
	cancel()
	if err := service.Run(cancelled); err != nil {
		t.Fatalf("Run on a cancelled context: %v", err)
	}
	directory, err := service.Directory(context.Background(), "atlas", "", catalog.Grant{})
	if err != nil {
		t.Fatalf("Directory: %v", err)
	}
	if directory.Generation != 0 {
		t.Fatalf("a cancelled loop synced generation %d", directory.Generation)
	}

	live, stop := context.WithTimeout(context.Background(), 100*time.Millisecond)
	defer stop()
	if err := service.Run(live); err != nil {
		t.Fatalf("Run: %v", err)
	}
	directory, err = service.Directory(context.Background(), "atlas", "", catalog.Grant{})
	if err != nil {
		t.Fatalf("Directory: %v", err)
	}
	if directory.Generation == 0 {
		t.Fatal("the live loop never synced a due source")
	}
}
