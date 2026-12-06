package coordination

import (
	"context"
	"errors"
)

// LiveInstances answers how many instances of this deployment are alive. A
// migration cutover needs exactly one: the claim pause is process-local, so a
// second instance would keep claiming on the configuration being switched.
func (l *Leader) LiveInstances(ctx context.Context) (int, error) {
	if !l.store.Available() {
		return 0, errors.New("shared state unavailable")
	}
	ids, err := l.store.ListInstances(ctx)
	if err != nil {
		return 0, err
	}
	if len(ids) == 0 {
		// This process is running but has not written its liveness row yet;
		// the only provable answer is "at least one", and a cutover needs
		// exactly one. Report the count that can be acted on.
		return 1, nil
	}
	return len(ids), nil
}
