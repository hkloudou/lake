package lake

import (
	"testing"

	"github.com/redis/go-redis/v9"
)

// TestNewUsesTheFixedKeyPrefix：公开的构造函数不接收前缀——每个 Redis 键都以
// "lake3" 开头，所以一个 Redis DB 只容纳一个 Lake。
func TestNewUsesTheFixedKeyPrefix(t *testing.T) {
	rdb := redis.NewClient(&redis.Options{Addr: unreachableRedis})
	t.Cleanup(func() { _ = rdb.Close() })
	c := New(rdb, memResolver())
	if got := c.idx.SampleKey("risk"); got != "lake3:m:risk" {
		t.Fatalf("sample memo key = %q, want %q", got, "lake3:m:risk")
	}
}

// TestNewPanicsOnNilArguments：缺少索引 Redis、Resolver、派生值缓存 Redis 或
// 事件处理函数属于编程错误，在传入的地方就报告。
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

// TestWithSnapTarget_PanicsOnAmbiguousTarget：无效的快照目标是构造时的编程
// 错误（包的策略：panic）。在 New 时就抓住它很重要，因为一个解析回来变成
// 另一个 bucket 的快照 URI，会在运行时卡死对已有快照的 catalog 的每次读取。
// 两者都为空是文档写明的“禁用”写法，不得 panic；只有一个为空则必须 panic。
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

	// 两者都为空 = “禁用自动快照”：对于把未设置的配置原样传进来的调用方，这
	// 仍然有效；这个选项必须是空操作，而不是 panic。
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
