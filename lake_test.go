package lake

import (
	"testing"

	"github.com/redis/go-redis/v9"
)

// TestNewUsesTheFixedKeyPrefix: the public constructor takes no prefix — every
// Redis key starts with "lake3", so one Redis DB holds one Lake.
func TestNewUsesTheFixedKeyPrefix(t *testing.T) {
	rdb := redis.NewClient(&redis.Options{Addr: unreachableRedis})
	t.Cleanup(func() { _ = rdb.Close() })
	c := New(rdb, memResolver())
	if got := c.idx.Prefix(); got != "lake3" {
		t.Fatalf("key prefix = %q, want %q", got, "lake3")
	}
	if got := c.idx.SampleKey("risk"); got != "lake3:m:risk" {
		t.Fatalf("sample memo key = %q, want %q", got, "lake3:m:risk")
	}
}

// TestNewPanicsOnNilArguments: a missing index Redis, Resolver, sample-cache
// Redis or event handler is a programmer error, reported where it is passed.
func TestNewPanicsOnNilArguments(t *testing.T) {
	rdb := redis.NewClient(&redis.Options{Addr: unreachableRedis})
	t.Cleanup(func() { _ = rdb.Close() })
	for name, fn := range map[string]func(){
		"nil redis":              func() { New(nil, memResolver()) },
		"nil resolver":           func() { New(rdb, nil) },
		"nil sample cache redis": func() { WithSampleCacheRedis(nil) },
		"nil event handler":      func() { New(rdb, memResolver()).Use(nil) },
	} {
		func() {
			defer func() {
				if recover() == nil {
					t.Errorf("%s: expected panic, got none", name)
				}
			}()
			fn()
		}()
	}
}

// TestWithSnapTarget_PanicsOnAmbiguousTarget: an invalid snap target is a
// construction-time programmer error (package policy: panic). Catching it at
// New matters because a snap URI that parses back to a different bucket
// would wedge every read of a snapshotted catalog at runtime. Both-empty is
// the documented "disabled" spelling and must NOT panic; one-empty must.
func TestWithSnapTarget_PanicsOnAmbiguousTarget(t *testing.T) {
	for _, tc := range []struct{ provider, bucket string }{
		{"oss", "bucket/sub"},
		{"os:s", "bucket"},
		{"", "bucket"},
		{"oss", ""},
	} {
		func() {
			defer func() {
				if recover() == nil {
					t.Fatalf("WithSnapTarget(%q, %q) must panic", tc.provider, tc.bucket)
				}
			}()
			WithSnapTarget(tc.provider, tc.bucket)
		}()
	}

	// Both-empty = "auto-snapshotting disabled": stays valid for callers that
	// pass unset config through; the option must be a no-op, not a panic.
	opt := &option{}
	WithSnapTarget("", "")(opt)
	if opt.snapProvider != "" || opt.snapBucket != "" {
		t.Fatalf("WithSnapTarget(\"\", \"\") must leave the target unset, got %q/%q", opt.snapProvider, opt.snapBucket)
	}
}

func TestWithSnapMinDeltas_PanicsBelowOne(t *testing.T) {
	defer func() {
		if recover() == nil {
			t.Fatal("WithSnapMinDeltas(0) must panic")
		}
	}()
	WithSnapMinDeltas(0)
}
