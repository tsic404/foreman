package remotemaint

import (
	"context"
	"fmt"
	"strings"
	"sync"
	"testing"
	"time"
)

func TestKeyedLockerSameDomain__SecondHolderWaitsForRelease(t *testing.T) {

	locker := NewKeyedLocker()
	key := domainKey("build-a", "src", "ws")
	unlockFirst, err := locker.Lock(t.Context(), key)
	if err != nil {
		t.Fatalf("first Lock: %v", err)
	}

	started := make(chan struct{})
	acquired := make(chan struct{})
	waitCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	go func() {
		close(started)
		unlock, err := locker.Lock(waitCtx, key)
		if err != nil {
			return
		}
		defer unlock()
		close(acquired)
	}()
	<-started

	select {
	case <-acquired:
		t.Fatal("second Lock succeeded while the domain was held")
	default:
	}

	unlockFirst()
	select {
	case <-acquired:
	case <-time.After(2 * time.Second):
		t.Fatal("second Lock did not proceed after the first released")
	}
}

func TestKeyedLockerDistinctDomains__LocksDoNotBlockEachOther(t *testing.T) {
	locker := NewKeyedLocker()
	unlockFirst, err := locker.Lock(t.Context(), "domain-a")
	if err != nil {
		t.Fatalf("first Lock: %v", err)
	}
	defer unlockFirst()

	ctx, cancel := context.WithTimeout(t.Context(), time.Second)
	defer cancel()
	unlockSecond, err := locker.Lock(ctx, "domain-b")
	if err != nil {
		t.Fatalf("distinct-domain Lock: %v", err)
	}
	unlockSecond()
}

func TestKeyedLockerCancelledWait__ReturnsContextError(t *testing.T) {
	locker := NewKeyedLocker()
	unlock, err := locker.Lock(t.Context(), "domain-a")
	if err != nil {
		t.Fatalf("first Lock: %v", err)
	}
	defer unlock()

	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	gotUnlock, err := locker.Lock(ctx, "domain-a")
	if err == nil {
		t.Fatalf("Lock on a held domain with a cancelled context succeeded")
	}
	if !strings.Contains(err.Error(), context.Canceled.Error()) {
		t.Fatalf("Lock error = %v, want context cancellation", err)
	}
	if gotUnlock != nil {
		t.Fatalf("Lock returned an unlock function alongside the error")
	}
}

func TestKeyedLockerReleaseTwice__DomainCanBeReacquired(t *testing.T) {
	locker := NewKeyedLocker()
	unlock, err := locker.Lock(t.Context(), "domain-a")
	if err != nil {
		t.Fatalf("first Lock: %v", err)
	}
	unlock()
	unlock()

	ctx, cancel := context.WithTimeout(t.Context(), time.Second)
	defer cancel()
	again, err := locker.Lock(ctx, "domain-a")
	if err != nil {
		t.Fatalf("Lock after double release: %v", err)
	}
	again()
}

func TestMemoryAuditorConcurrentRecords__EveryEntryKept(t *testing.T) {
	auditor := NewMemoryAuditor()
	const records = 64
	var wg sync.WaitGroup
	wg.Add(records)
	for i := range records {
		go func(i int) {
			defer wg.Done()
			auditor.Record(context.Background(), AuditEntry{Action: AuditSkip, ObjectID: fmt.Sprintf("obj-%d", i)})
		}(i)
	}
	wg.Wait()

	entries := auditor.Entries()
	if len(entries) != records {
		t.Fatalf("Entries length = %d, want %d", len(entries), records)
	}
	seen := make(map[string]bool, records)
	for _, entry := range entries {
		seen[entry.ObjectID] = true
	}
	if len(seen) != records {
		t.Fatalf("distinct entries = %d, want %d", len(seen), records)
	}
}

func TestMemoryAuditorEntries__ReturnedSliceIsIndependentCopy(t *testing.T) {
	auditor := NewMemoryAuditor()
	auditor.Record(context.Background(), AuditEntry{Action: AuditSkip, ObjectID: "obj-1", Reason: "first"})
	auditor.Record(context.Background(), AuditEntry{Action: AuditReclaim, ObjectID: "obj-2", Reason: "second"})

	first := auditor.Entries()
	if len(first) != 2 || first[0].Reason != "first" || first[1].Reason != "second" {
		t.Fatalf("Entries = %+v, want both entries in record order", first)
	}
	first[0].Reason = "mutated"

	second := auditor.Entries()
	if second[0].Reason != "first" {
		t.Fatalf("Entries = %+v, want a copy unaffected by the caller", second)
	}
}

func TestMemoryAuditorZeroValue__RecordsAndReads(t *testing.T) {
	var auditor MemoryAuditor
	auditor.Record(context.Background(), AuditEntry{Action: AuditSkip})
	if entries := auditor.Entries(); len(entries) != 1 || entries[0].Action != AuditSkip {
		t.Fatalf("Entries = %+v, want the recorded decision", entries)
	}
}
func TestKeyedLockerZeroValue__LocksAndReleases(t *testing.T) {
	var locker KeyedLocker
	unlock, err := locker.Lock(t.Context(), "domain-a")
	if err != nil {
		t.Fatalf("zero-value Lock: %v", err)
	}
	unlock()

	ctx, cancel := context.WithTimeout(t.Context(), time.Second)
	defer cancel()
	again, err := locker.Lock(ctx, "domain-a")
	if err != nil {
		t.Fatalf("Lock after release: %v", err)
	}
	again()
}
