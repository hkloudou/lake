package lake

import (
	"context"
	"errors"
	"testing"

	"github.com/hkloudou/lake/v3/storage"
)

// TestSaveSnapshot_EmitsSnapshotErrorEvent: the snapshot save runs
// fire-and-forget off the read path, so its error never reaches a caller —
// the SnapshotError event is the only way an operator can notice a snap
// target that never works (bad credentials, missing bucket, down store).
func TestSaveSnapshot_EmitsSnapshotErrorEvent(t *testing.T) {
	resolve := func(_ storage.Kind, _, _ string) (storage.Storage, error) {
		return nil, errIntentional // every resolution fails, incl. the snap target
	}
	c := newDeadClientOpts(t, resolve, WithSnapTarget("mem", "snaps"))
	spy := &spyHandler{}
	c.Use(spy.handler())

	_, err := c.saveSnapshot(context.Background(), "users",
		TimeSeqID{Timestamp: 1700000000, SeqID: 1}, "0", []byte("{}"))
	if err == nil {
		t.Fatal("expected saveSnapshot error, got nil")
	}
	if !spy.seen("SnapshotError") {
		t.Fatal("SnapshotError event must be emitted when the snapshot save fails")
	}
}

// TestSaveSnapshotGuarded_PanicIsContainedAndObservable: a snap backend that
// PANICS (rather than returning an error) unwinds past saveSnapshot's
// error-emit (named err is nil during unwinding). The guarded wrapper must
// both contain the panic — it runs on a goroutine nothing can recover — and
// still emit SnapshotError, or a panicking snap target would fail forever
// with zero signal.
func TestSaveSnapshotGuarded_PanicIsContainedAndObservable(t *testing.T) {
	resolve := func(_ storage.Kind, _, _ string) (storage.Storage, error) {
		panic("resolver boom")
	}
	c := newDeadClientOpts(t, resolve, WithSnapTarget("mem", "snaps"))
	spy := &spyHandler{}
	c.Use(spy.handler())

	// Must not panic the caller (stands in for the detached goroutine).
	c.saveSnapshotAsync("users", TimeSeqID{Timestamp: 1700000000, SeqID: 1}, "0", []byte("{}"))

	if !spy.seen("SnapshotError") {
		t.Fatal("SnapshotError event must be emitted when the snapshot save panics")
	}
}

// TestSaveSnapshotGuarded_SurvivesAHandlerThatPanics: a handler that panics
// on SnapshotError panics twice here — once on the event for the failed save,
// and again on the event that reports that first panic. Neither may leave the
// detached goroutine.
func TestSaveSnapshotGuarded_SurvivesAHandlerThatPanics(t *testing.T) {
	resolve := func(_ storage.Kind, _, _ string) (storage.Storage, error) {
		return nil, errors.New("no such bucket")
	}
	c := newDeadClientOpts(t, resolve, WithSnapTarget("mem", "snaps"))
	calls := 0
	c.Use(func(_, event string, attrs map[string]any) {
		if event == "SnapshotError" {
			calls++
			_ = attrs["err"].(error) // the attribute is a string: this panics
		}
	})

	c.saveSnapshotAsync("users", TimeSeqID{Timestamp: 1700000000, SeqID: 1}, "0", []byte("{}"))

	if calls != 2 {
		t.Fatalf("handler saw %d SnapshotError events, want 2", calls)
	}
}
