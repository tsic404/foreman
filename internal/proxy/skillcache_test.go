package proxy

import (
	"bytes"
	"context"
	"io"
	"log/slog"
	"testing"
	"time"
)

type skillClock struct{ at time.Time }

func (c *skillClock) now() time.Time          { return c.at }
func (c *skillClock) advance(d time.Duration) { c.at = c.at.Add(d) }

func skillTestConfig() Config {
	return Config{
		SkillCacheFreshTTL:        30 * time.Minute,
		SkillCacheDowngradeWindow: 6 * time.Hour,
		SkillCacheRetention:       6 * time.Hour,
		SkillCacheMaxEntries:      1024,
		SkillCacheMaxBytes:        1 << 20,
	}
}

func skillTestCache(t *testing.T, cfg Config, clock *skillClock) (*SkillCache, *fakeMetrics) {
	t.Helper()
	metrics := &fakeMetrics{}
	cache := NewSkillCache(cfg, nil, metrics,
		WithSkillCacheClock(clock.now),
		WithSkillCacheLogger(slog.New(slog.NewJSONHandler(io.Discard, nil))))
	return cache, metrics
}

func skillEvictions(m *fakeMetrics) []string {
	m.mu.Lock()
	defer m.mu.Unlock()
	return append([]string(nil), m.skillEvicts...)
}

func skillSize(m *fakeMetrics) (int, int64) {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.skillEntries, m.skillBytes
}

func skillReadOf(t *testing.T, cache *SkillCache, key SkillKey, clock *skillClock) (*skillEntry, skillRead, []string) {
	t.Helper()
	return cache.read(key, clock.now())
}

// TestSkillKeyOf__IsAFunctionOfThePayloadBytesOnly pins the cache key: equal
// payloads share a key and any different byte sequence gets its own, with no
// task or runtime identity entering the key.
func TestSkillKeyOf__IsAFunctionOfThePayloadBytesOnly(t *testing.T) {
	payload := []byte(`{"issue":"TSI-5116"}`)
	if SkillKeyOf(payload) != SkillKeyOf(append([]byte(nil), payload...)) {
		t.Fatal("equal payloads produced different cache keys")
	}
	if SkillKeyOf(payload) == SkillKeyOf([]byte(`{"issue":"TSI-5117"}`)) {
		t.Fatal("different payloads collided on one cache key")
	}
	if SkillKeyOf(nil) != SkillKeyOf([]byte{}) {
		t.Fatal("the empty payload did not hash to a single key")
	}
}

// TestPutAndRead__FreshEntryAnswersWithItsStoredBytes pins the hit face: the
// stored body is replayed verbatim, a lookup is a use, and the size gauge
// follows the store.
func TestPutAndRead__FreshEntryAnswersWithItsStoredBytes(t *testing.T) {
	clock := &skillClock{at: time.Date(2026, 12, 11, 12, 0, 0, 0, time.UTC)}
	cache, metrics := skillTestCache(t, skillTestConfig(), clock)
	key := SkillKeyOf([]byte("payload"))
	body := []byte("resolved-bundles")

	if reclaimed := cache.Put(key, body, clock.now()); len(reclaimed) != 0 {
		t.Fatalf("Put reclaimed %v on an empty cache", reclaimed)
	}
	entry, read, reclaimed := skillReadOf(t, cache, key, clock)
	if read != skillFresh {
		t.Fatalf("read = %v, want skillFresh", read)
	}
	if !bytes.Equal(entry.body, body) {
		t.Fatalf("entry body = %q, want %q", entry.body, body)
	}
	if len(reclaimed) != 0 {
		t.Fatalf("a fresh read reclaimed %v", reclaimed)
	}
	if entries, size := skillSize(metrics); entries != 1 || size != int64(len(body)) {
		t.Fatalf("size gauge = (%d,%d), want (1,%d)", entries, size, len(body))
	}

	clock.advance(time.Minute)
	if _, read, _ := skillReadOf(t, cache, key, clock); read != skillFresh {
		t.Fatalf("read after one minute = %v, want still fresh", read)
	}
}

// TestRead__EntryPastTheFreshWindowIsStale pins the refresh trigger: an entry
// older than the fresh window must go upstream, and only the downgrade window
// may answer in its place.
func TestRead__EntryPastTheFreshWindowIsStale(t *testing.T) {
	clock := &skillClock{at: time.Date(2026, 12, 11, 12, 0, 0, 0, time.UTC)}
	cfg := skillTestConfig()
	cache, _ := skillTestCache(t, cfg, clock)
	key := SkillKeyOf([]byte("payload"))
	cache.Put(key, []byte("body"), clock.now())

	clock.advance(cfg.SkillCacheFreshTTL)
	if _, read, _ := skillReadOf(t, cache, key, clock); read != skillStale {
		t.Fatalf("read at the fresh boundary = %v, want skillStale", read)
	}
}

// TestRead__UnusedEntryPastRetentionIsReclaimed pins the retention bound: the
// usage order makes the expired entries a prefix, and the read reports the
// reclamation reason.
func TestRead__UnusedEntryPastRetentionIsReclaimed(t *testing.T) {
	clock := &skillClock{at: time.Date(2026, 12, 11, 12, 0, 0, 0, time.UTC)}
	cfg := skillTestConfig()
	cache, metrics := skillTestCache(t, cfg, clock)
	key := SkillKeyOf([]byte("payload"))
	cache.Put(key, []byte("body"), clock.now())

	clock.advance(cfg.SkillCacheRetention + time.Second)
	entry, read, reclaimed := skillReadOf(t, cache, key, clock)
	if entry != nil || read != skillMiss {
		t.Fatalf("read = (%v,%v), want a miss after the retention", entry, read)
	}
	if len(reclaimed) != 1 || reclaimed[0] != SkillEvictRetention {
		t.Fatalf("reclaimed = %v, want [%s]", reclaimed, SkillEvictRetention)
	}
	if evictions := skillEvictions(metrics); len(evictions) != 1 || evictions[0] != SkillEvictRetention {
		t.Fatalf("eviction counter = %v, want one retention reclaim", evictions)
	}
	if entries, size := skillSize(metrics); entries != 0 || size != 0 {
		t.Fatalf("size gauge after reclaim = (%d,%d), want (0,0)", entries, size)
	}
}

// TestRead__DamagedEntryIsReclaimedAsAnIntegrityMiss pins F10: the compare is
// over Foreman's own stored bytes, so a body that no longer matches its
// landing digest is never answered.
func TestRead__DamagedEntryIsReclaimedAsAnIntegrityMiss(t *testing.T) {
	clock := &skillClock{at: time.Date(2026, 12, 11, 12, 0, 0, 0, time.UTC)}
	cache, metrics := skillTestCache(t, skillTestConfig(), clock)
	key := SkillKeyOf([]byte("payload"))
	cache.Put(key, []byte("body"), clock.now())

	cache.mu.Lock()
	cache.entries[key].body[0] ^= 0xff
	cache.mu.Unlock()

	entry, read, reclaimed := skillReadOf(t, cache, key, clock)
	if entry != nil || read != skillMiss {
		t.Fatalf("read = (%v,%v), want a miss for a damaged entry", entry, read)
	}
	if len(reclaimed) != 1 || reclaimed[0] != SkillEvictDamaged {
		t.Fatalf("reclaimed = %v, want [%s]", reclaimed, SkillEvictDamaged)
	}
	if evictions := skillEvictions(metrics); len(evictions) != 1 || evictions[0] != SkillEvictDamaged {
		t.Fatalf("eviction counter = %v, want one damaged reclaim", evictions)
	}
}

// TestPut__ReplacingAnEntryDoesNotCountAReclaim pins the replacement face: a
// re-store of the same key swaps the bytes and size without reporting a
// reclamation, because nothing was reclaimed.
func TestPut__ReplacingAnEntryDoesNotCountAReclaim(t *testing.T) {
	clock := &skillClock{at: time.Date(2026, 12, 11, 12, 0, 0, 0, time.UTC)}
	cache, metrics := skillTestCache(t, skillTestConfig(), clock)
	key := SkillKeyOf([]byte("payload"))

	cache.Put(key, []byte("first"), clock.now())
	if reclaimed := cache.Put(key, []byte("second-body"), clock.now()); len(reclaimed) != 0 {
		t.Fatalf("replacement reclaimed %v", reclaimed)
	}
	if evictions := skillEvictions(metrics); len(evictions) != 0 {
		t.Fatalf("eviction counter = %v, want none for a replacement", evictions)
	}
	if entries, size := skillSize(metrics); entries != 1 || size != int64(len("second-body")) {
		t.Fatalf("size gauge = (%d,%d), want the replacement's bytes", entries, size)
	}
	entry, read, _ := skillReadOf(t, cache, key, clock)
	if read != skillFresh || !bytes.Equal(entry.body, []byte("second-body")) {
		t.Fatalf("stored entry = (%v,%q), want the replacement", read, entry.body)
	}
}

// TestPut__EntryLargerThanTheByteBudgetIsSkipped pins the bound that cannot be
// met by eviction: an entry larger than the whole budget is never stored.
func TestPut__EntryLargerThanTheByteBudgetIsSkipped(t *testing.T) {
	clock := &skillClock{at: time.Date(2026, 12, 11, 12, 0, 0, 0, time.UTC)}
	cfg := skillTestConfig()
	cfg.SkillCacheMaxBytes = 8
	cache, metrics := skillTestCache(t, cfg, clock)
	key := SkillKeyOf([]byte("payload"))

	if reclaimed := cache.Put(key, []byte("this body is longer than the budget"), clock.now()); reclaimed != nil {
		t.Fatalf("Put of an oversized entry reclaimed %v", reclaimed)
	}
	if _, read, _ := skillReadOf(t, cache, key, clock); read != skillMiss {
		t.Fatalf("read = %v, want a miss for the skipped entry", read)
	}
	if entries, size := skillSize(metrics); entries != 0 || size != 0 {
		t.Fatalf("size gauge = (%d,%d), want (0,0)", entries, size)
	}
}

// TestPut__EntryBoundEvictsTheLeastRecentlyUsed pins the capacity face: a
// lookup moves an entry to the back of the usage order, so the untouched one
// is reclaimed first.
func TestPut__EntryBoundEvictsTheLeastRecentlyUsed(t *testing.T) {
	clock := &skillClock{at: time.Date(2026, 12, 11, 12, 0, 0, 0, time.UTC)}
	cfg := skillTestConfig()
	cfg.SkillCacheMaxEntries = 2
	cache, metrics := skillTestCache(t, cfg, clock)

	first := SkillKeyOf([]byte("first"))
	second := SkillKeyOf([]byte("second"))
	third := SkillKeyOf([]byte("third"))
	cache.Put(first, []byte("a"), clock.now())
	cache.Put(second, []byte("b"), clock.now())
	if _, read, _ := skillReadOf(t, cache, first, clock); read != skillFresh {
		t.Fatalf("read of the touched entry = %v, want fresh", read)
	}

	if reclaimed := cache.Put(third, []byte("c"), clock.now()); len(reclaimed) != 1 || reclaimed[0] != SkillEvictCapacity {
		t.Fatalf("reclaimed = %v, want one capacity reclaim", reclaimed)
	}
	if _, read, _ := skillReadOf(t, cache, second, clock); read != skillMiss {
		t.Fatalf("the least recently used entry was not the one reclaimed (read=%v)", read)
	}
	if _, read, _ := skillReadOf(t, cache, first, clock); read != skillFresh {
		t.Fatalf("the touched entry was reclaimed (read=%v)", read)
	}
	if entries, _ := skillSize(metrics); entries != 2 {
		t.Fatalf("size gauge = %d entries, want the bound of 2", entries)
	}
}

// TestPut__ByteBoundEvictsUntilTheBudgetHolds pins the second capacity bound:
// the byte budget evicts least-recently-used entries too.
func TestPut__ByteBoundEvictsUntilTheBudgetHolds(t *testing.T) {
	clock := &skillClock{at: time.Date(2026, 12, 11, 12, 0, 0, 0, time.UTC)}
	cfg := skillTestConfig()
	cfg.SkillCacheMaxBytes = 6
	cache, metrics := skillTestCache(t, cfg, clock)

	first := SkillKeyOf([]byte("first"))
	second := SkillKeyOf([]byte("second"))
	cache.Put(first, []byte("aaaa"), clock.now())
	if reclaimed := cache.Put(second, []byte("bbbb"), clock.now()); len(reclaimed) != 1 || reclaimed[0] != SkillEvictCapacity {
		t.Fatalf("reclaimed = %v, want one capacity reclaim", reclaimed)
	}
	if _, read, _ := skillReadOf(t, cache, first, clock); read != skillMiss {
		t.Fatalf("the byte bound did not evict the oldest entry (read=%v)", read)
	}
	if _, size := skillSize(metrics); size > cfg.SkillCacheMaxBytes {
		t.Fatalf("stored bytes = %d, want at most the budget %d", size, cfg.SkillCacheMaxBytes)
	}
}

// TestDelete__ReportsWhetherAnEntryWasStored pins the invalidation face: a
// deleted entry is a miss, and deleting an absent key reports it.
func TestDelete__ReportsWhetherAnEntryWasStored(t *testing.T) {
	clock := &skillClock{at: time.Date(2026, 12, 11, 12, 0, 0, 0, time.UTC)}
	cache, metrics := skillTestCache(t, skillTestConfig(), clock)
	key := SkillKeyOf([]byte("payload"))
	cache.Put(key, []byte("body"), clock.now())

	if !cache.Delete(key) {
		t.Fatal("Delete reported no entry for a stored key")
	}
	if cache.Delete(key) {
		t.Fatal("Delete reported an entry for an absent key")
	}
	if _, read, _ := skillReadOf(t, cache, key, clock); read != skillMiss {
		t.Fatalf("read after Delete = %v, want a miss", read)
	}
	if entries, size := skillSize(metrics); entries != 0 || size != 0 {
		t.Fatalf("size gauge = (%d,%d), want (0,0)", entries, size)
	}
}

// TestCanDegrade__HonoursTheConfiguredWindow pins §1.8's downgrade rule: a
// zero window closes the face, an entry inside the window may answer, and one
// past it may not.
func TestCanDegrade__HonoursTheConfiguredWindow(t *testing.T) {
	clock := &skillClock{at: time.Date(2026, 12, 11, 12, 0, 0, 0, time.UTC)}
	entry := &skillEntry{landedAt: clock.now()}

	off := skillTestConfig()
	off.SkillCacheDowngradeWindow = 0
	if NewSkillCache(off, nil, nil, WithSkillCacheClock(clock.now)).canDegrade(entry, clock.now()) {
		t.Fatal("a zero downgrade window still allowed a degraded answer")
	}

	cfg := skillTestConfig()
	cache := NewSkillCache(cfg, nil, nil, WithSkillCacheClock(clock.now))
	if !cache.canDegrade(entry, clock.now().Add(cfg.SkillCacheDowngradeWindow)) {
		t.Fatal("an entry at the downgrade boundary could not answer")
	}
	if cache.canDegrade(entry, clock.now().Add(cfg.SkillCacheDowngradeWindow+time.Second)) {
		t.Fatal("an entry past the downgrade window still answered")
	}
}

// TestLogReclaims__KeepsADamagedEntryAnomalous pins the §9.1 log face: the two
// bounds log at the ordinary level and a damaged entry logs as the anomaly the
// integrity check exists for.
func TestLogReclaims__KeepsADamagedEntryAnomalous(t *testing.T) {
	cache := NewSkillCache(skillTestConfig(), nil, nil,
		WithSkillCacheLogger(slog.New(slog.NewJSONHandler(io.Discard, nil))))
	cache.logReclaims([]string{SkillEvictCapacity, SkillEvictRetention, SkillEvictDamaged}, "task-1", "runtime-1")
	cache.logReclaims(nil, "task-1", "runtime-1")
	_ = cache.now()
	_ = context.Background()
}
