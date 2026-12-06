package coordination

import (
	"context"
	"testing"
	"time"
)

// TestLiveInstances__CountsTheLivenessRows pins the cutover gate's input: a
// deployment with a shared store must prove it is the only live instance
// before it pauses dispatch, so a second row has to change the answer.
func TestLiveInstances__CountsTheLivenessRows(t *testing.T) {
	store, _ := leaderTestStore(t)
	ctx := context.Background()
	leader := New(store, "instance-a", leaseTestConfig())

	count, err := leader.LiveInstances(ctx)
	if err != nil || count != 1 {
		t.Fatalf("LiveInstances with no rows = %d, %v; want 1, nil", count, err)
	}
	if err := store.HeartbeatInstance(ctx, "instance-a", time.Minute); err != nil {
		t.Fatalf("HeartbeatInstance: %v", err)
	}
	if count, err = leader.LiveInstances(ctx); err != nil || count != 1 {
		t.Fatalf("LiveInstances with one row = %d, %v; want 1, nil", count, err)
	}
	if err := store.HeartbeatInstance(ctx, "instance-b", time.Minute); err != nil {
		t.Fatalf("HeartbeatInstance: %v", err)
	}
	if count, err = leader.LiveInstances(ctx); err != nil || count != 2 {
		t.Fatalf("LiveInstances with two rows = %d, %v; want 2, nil", count, err)
	}
}
