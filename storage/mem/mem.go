// Package mem 是一个内存存储后端，用于测试和本地开发。一个 Store 可以给出
// 多个 bucket。它不做预签名；测试用 PutWithMeta 来代替客户端的上传。
package mem

import (
	"context"
	"fmt"
	"maps"
	"sync"

	"github.com/hkloudou/lake/v3/storage"
)

// Store 是一个进程内的对象存储。
type Store struct {
	mu sync.RWMutex
	m  map[string]object // "bucket/path" -> 对象
}

type object struct {
	data []byte
	meta map[string]string
}

func New() *Store { return &Store{m: map[string]object{}} }

// Bucket 返回一个限定在单个 bucket 上的 Storage；在 storage.Resolver 里使用
// 它。它还能删除（storage.Deleter），并能返回对象的元数据
// （storage.MetaGetter）。
func (s *Store) Bucket(name string) *Bucket { return &Bucket{s: s, bucket: name} }

// Bucket 是 Store 的一个 bucket。
type Bucket struct {
	s      *Store
	bucket string
}

var (
	_ storage.Storage    = (*Bucket)(nil)
	_ storage.Deleter    = (*Bucket)(nil)
	_ storage.MetaGetter = (*Bucket)(nil)
)

func (v *Bucket) key(path string) string { return v.bucket + "/" + path }

func (v *Bucket) Get(ctx context.Context, path string) ([]byte, error) {
	data, _, err := v.GetWithMeta(ctx, path)
	return data, err
}

func (v *Bucket) GetWithMeta(_ context.Context, path string) ([]byte, map[string]string, error) {
	v.s.mu.RLock()
	o, ok := v.s.m[v.key(path)]
	v.s.mu.RUnlock()
	if !ok {
		return nil, nil, fmt.Errorf("mem: not found: %s", v.key(path))
	}
	return append([]byte(nil), o.data...), maps.Clone(o.meta), nil
}

func (v *Bucket) Put(ctx context.Context, path string, data []byte) error {
	return v.PutWithMeta(ctx, path, data, nil)
}

// PutWithMeta 保存一个带用户元数据的对象，就像在真实的对象存储里通过预签名
// URL 上传那样。
func (v *Bucket) PutWithMeta(_ context.Context, path string, data []byte, meta map[string]string) error {
	o := object{data: append([]byte(nil), data...), meta: maps.Clone(meta)}
	v.s.mu.Lock()
	v.s.m[v.key(path)] = o
	v.s.mu.Unlock()
	return nil
}

// Delete 删除对象；对象不在那里不算错误。
func (v *Bucket) Delete(_ context.Context, path string) error {
	v.s.mu.Lock()
	delete(v.s.m, v.key(path))
	v.s.mu.Unlock()
	return nil
}
