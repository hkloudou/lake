package lake

import (
	"context"
	"testing"
)

func TestCatalogValidation_List(t *testing.T) {
	c := newDeadClient(t)

	res := c.List(context.Background(), "bad:name")
	if !isValidationErr(res.Err) {
		t.Fatalf("expected catalog validation error in ListResult.Err, got %v", res.Err)
	}
}

func TestCatalogValidation_BatchListMixesGoodAndBad(t *testing.T) {
	c := newDeadClient(t)

	out := c.BatchList(context.Background(), []string{"good", "bad|name"})
	if got := len(out); got != 2 {
		t.Fatalf("expected 2 results, got %d", got)
	}
	if !isValidationErr(out["bad|name"].Err) {
		t.Fatalf("expected validation error for bad name, got %v", out["bad|name"].Err)
	}
	if out["good"].Err == nil {
		t.Fatalf("expected a connection error for the good name (Redis unreachable), got nil")
	}
	if isValidationErr(out["good"].Err) {
		t.Fatalf("good name should not get a validation error, got %v", out["good"].Err)
	}
}

// TestBatchList_ACatalogNamedTwiceIsListedOnce: the answer is a map by
// catalog, so a name given twice is one entry, and it is one listing and one
// event too, the name being valid or not.
func TestBatchList_ACatalogNamedTwiceIsListedOnce(t *testing.T) {
	c, spy := newClientWithSpy(t)
	out := c.BatchList(context.Background(), []string{"a", "b", "a", "bad|name", "a", "bad|name"})
	if len(out) != 3 || out["a"] == nil || out["b"] == nil || !isValidationErr(out["bad|name"].Err) {
		t.Fatalf("results = %v", out)
	}
	spy.mu.Lock()
	defer spy.mu.Unlock()
	if len(spy.events) != 3 {
		t.Fatalf("events = %v, want one BatchList for each of the three names", spy.events)
	}
}
