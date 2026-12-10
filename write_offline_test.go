package lake

import (
	"context"
	"testing"
)

func TestNewWriteHandle_NilResolverIsAnError(t *testing.T) {
	req := WriteRequest{Catalog: "users", Path: "/", MergeType: MergeTypeReplace, Provider: "mem", Bucket: "data"}
	if _, err := NewWriteHandle(context.Background(), req, nil); err == nil {
		t.Fatal("nil resolver must be an error, not a panic")
	}
}

// TestNewWriteHandle_RequiresPresigner: a backend without presign capability
// (the memory backend) cannot start a write.
func TestNewWriteHandle_RequiresPresigner(t *testing.T) {
	req := WriteRequest{Catalog: "users", Path: "/", MergeType: MergeTypeReplace, Provider: "mem", Bucket: "data"}
	if _, err := NewWriteHandle(context.Background(), req, memResolver()); err != ErrPresignNotSupported {
		t.Fatalf("err = %v, want ErrPresignNotSupported", err)
	}
}
