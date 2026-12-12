// Package file 把 Lake 的对象存放在一棵目录树里：本地磁盘、NAS 挂载、
// JuiceFS。它以两种角色提供这棵树。
//
// NewCache 是放在 bucket 前面的缓存：bucket 仍是权威的存放处，由目录来回答
// 读取。这是本地磁盘该担任的角色：本地磁盘快，但不该是一个 catalog 唯一的快照
// 所在的地方。
//
// New 是一个存储后端：一个 Store 提供多个 bucket，每个 bucket 是根目录下的
// 一个目录。文件系统无法为上传做预签名，所以这个后端存放的是 Lake 自己写入的
// 东西，即快照，而不是客户端上传的 delta。这样一来，读取某个 catalog 的每个
// 进程都必须看到同一棵树；根目录在每台机器上可以挂载在不同的位置，因为
// 记录下来的 URI 只指明 bucket 和它下面的路径。
//
// 这棵树本意是用作缓存。New 会把文件的字节刷到磁盘，但不同步它所在的目录，
// 所以崩溃前刚写入的文件能否保住它的名字，取决于文件系统。Put 一旦返回，索引
// 就记下这个快照；如果名字丢了，对该 catalog 的每次读取都失败。只有在自身就能
// 让重命名持久的文件系统上，才把 New 用作快照的存储，绝不要用在本地磁盘上。
//
// catalog 名区分大小写，所以 Store 底下的文件系统也必须区分；Cache 则拿
// 被请求的名字去校验每个文件，不需要这个条件。一个 catalog 的快照文件放在
// 以它的名字命名的目录里，与它下级 catalog 的目录并排；这两者绝不会重名，因为
// catalog 名的一段里没有 "."，开头的那一个除外。
package file

import (
	"context"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"

	"github.com/hkloudou/lake/v3/storage"
)

// Store 是一棵由 bucket 组成的目录树。
type Store struct{ root string }

// New 返回一个以目录 root 为根的 Store。在第一次 Put 之前，不创建任何东西。
func New(root string) *Store { return &Store{root: root} }

// Bucket 返回一个限定于某个 bucket 的 Storage，它的对象位于 root/name 之下；
// 在 storage.Resolver 里使用它。
func (s *Store) Bucket(name string) storage.Storage { return bucket{s.root, name} }

type bucket struct{ root, name string }

// file 把一个对象路径映射到它的文件。两个部分都必须留在根目录之内：
// 是绝对路径的名字，或者用 ".." 爬出去的名字，都被拒绝。检查只针对名字。
// 树里的符号链接会被跟随：Lake 做的任何事都不会创建符号链接，所以它是运维人员
// 自己建的，例如放在另一块磁盘上的一个 bucket。
func (b bucket) file(path string) (string, error) {
	if !filepath.IsLocal(b.name) || !filepath.IsLocal(filepath.FromSlash(path)) {
		return "", fmt.Errorf("file: %q/%q is not a path inside the store", b.name, path)
	}
	return filepath.Join(b.root, b.name, filepath.FromSlash(path)), nil
}

func (b bucket) Get(_ context.Context, path string) ([]byte, error) {
	name, err := b.file(path)
	if err != nil {
		return nil, err
	}
	data, err := os.ReadFile(name)
	if err != nil {
		return nil, fmt.Errorf("file: get: %w", err)
	}
	return data, nil
}

// Put 写入对象时，读取方看到的要么是旧文件，要么是完整的新文件，绝不会是它的
// 一部分。字节在重命名之前刷到磁盘；重命名之后不同步目录（见包文档）。
func (b bucket) Put(_ context.Context, path string, data []byte) error {
	name, err := b.file(path)
	if err != nil {
		return err
	}
	return writeFile(name, true, data)
}

// Delete 删除对象的文件；文件不存在不算错误。
func (b bucket) Delete(_ context.Context, path string) error {
	name, err := b.file(path)
	if err != nil {
		return err
	}
	if err := os.Remove(name); err != nil && !errors.Is(err, fs.ErrNotExist) {
		return fmt.Errorf("file: delete: %w", err)
	}
	return nil
}

// writeFile 把 parts 一个接一个地放到 name：先写进同一目录里的一个临时文件，
// 写完整后再重命名到位。带 flush 时，字节在重命名之前被强制写到磁盘，所以这个
// 名字绝不会指向一个可能被崩溃弄得不完整的文件。
func writeFile(name string, flush bool, parts ...[]byte) (err error) {
	dir := filepath.Dir(name)
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return fmt.Errorf("file: put: %w", err)
	}
	// ".put.NNN" 有两个点，所以它绝不会是某个 catalog 的文件夹名。
	tmp, err := os.CreateTemp(dir, ".put.*")
	if err != nil {
		return fmt.Errorf("file: put: %w", err)
	}
	defer func() {
		if err != nil {
			_ = tmp.Close()
			_ = os.Remove(tmp.Name())
			err = fmt.Errorf("file: put: %w", err)
		}
	}()
	for _, part := range parts {
		if _, err = tmp.Write(part); err != nil {
			return err
		}
	}
	if err = tmp.Chmod(0o644); err != nil { // CreateTemp 创建的文件只有属主可访问
		return err
	}
	if flush {
		if err = tmp.Sync(); err != nil {
			return err
		}
	}
	if err = tmp.Close(); err != nil {
		return err
	}
	return os.Rename(tmp.Name(), name)
}
