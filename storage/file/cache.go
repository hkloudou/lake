package file

import (
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"time"

	"github.com/hkloudou/lake/v3/internal/objkey"
	"github.com/hkloudou/lake/v3/internal/xsync"
)

// Cache 把缓存的快照放在一棵目录树里，每个条目一个文件，位于
// root/namespace/key。它有 cached.Cache 的方法，所以 cached.NewRedisCache
// 能放的地方它也能放：放在一个 bucket 前面，而 bucket 仍是权威的存放处。
//
// 快照永远不变，而且一个 catalog 只有最新的那些快照才会被读取，所以没有东西
// 按年龄过期。取而代之，每个目录保留自己历史的一个窗口：截止点（即文件名里
// tsSeq 的 "{ts}"）落在该目录最新快照的截止点往前一个窗口之内的那些快照。写入
// 一个条目时，早于这个窗口的快照被删除。窗口按 catalog 自己的时间线计量，
// 而不是按时钟：每天做一次快照的 catalog 保留它最新的那个快照，每秒做一次
// 快照的 catalog 保留最近几分钟的快照。修剪够不到的东西，即再也没人写入的
// catalog 的最后几个快照，由 Sweep 在程序调用它时按年龄删除，而且它放过仍在
// 被读取的东西：一次命中会刷新一个已有一小时没被动过的文件的时间。没有任何
// 东西在后台运行。
//
// 每个文件都可以随时消失而无害：缺失或读不出的条目是一次未命中，由 bucket 来
// 回答，写入失败则被忽略。所以磁盘写满，或者 Sweep 与读取方同时运行，代价只是
// 对 bucket 的读取，绝不会是一个错误。
//
// 缓存绝不能用错误的字节来回答，所以每个文件以四个字节结尾，文件的其余部分
// 必须与它们相符：这四个字节是对条目名、一个零字节和内容计算的 CRC-32C，
// 大端序。内容在前，就是快照原样。
//
// 校验不通过的文件和缺失的文件一样，是一次未命中。这包括被崩溃截短的文件
// （这也是写入不刷到磁盘的原因）、后来损坏的文件，以及属于另一个条目的文件：
// 在不区分文件名大小写的文件系统上（macOS 和 Windows 的默认情况），catalog
// "Users" 和 "users" 共用它们的文件，而每一个仍然只会拿到自己的快照，因为名字
// 是被校验内容的一部分。没有版本字段：任何其他布局的文件都通不过校验，
// 并在下一次加载时被重写。
//
// 已知并接受：在这样的文件系统上，这两个 catalog 也共用它们的窗口，因为窗口
// 是按目录保留的。写入较少的那个于是可能永远留不在缓存里，对它的每次读取
// 都走到后端。无论哪种情况，它读到的都是对的；只是缓存的作用变小了。
type Cache struct {
	root   string
	window uint64 // 秒
	flight xsync.SingleFlight[[]byte]
}

// DefaultWindow 是没有指定窗口时 Cache 保留的窗口。
const DefaultWindow = 5 * time.Minute

// touchAfter 是一个仍在被读取的文件的修改时间可以旧到什么程度，过了这个程度，
// 一次命中就把它设为现在。它把由此带来的写入控制在每个文件每小时一次，
// 也意味着 Sweep 绝不会删除在它的年龄减去这一小时之内被读取过的文件。
const touchAfter = time.Hour

// NewCache 返回目录 root 下的一个 Cache，它为每个 catalog 保留其最新快照往前
// 一个窗口之内的快照。短于一秒的窗口，包括零，表示 DefaultWindow。
//
// 窗口是读取方在列出一个 catalog 与获取它被指向的那个快照之间最多可以花多长
// 时间，而仍能在这里找到这个快照。它的代价是磁盘：一个目录存着这段时间跨度内
// 保存的每一个快照，所以每秒做十次快照的 catalog 在默认值下存着 3,000 个。
// 给这样的 catalog 一个更短的窗口。在存入第一个条目之前，不创建任何东西。
func NewCache(root string, window time.Duration) *Cache {
	if window < time.Second {
		window = DefaultWindow
	}
	return &Cache{root: root, window: uint64(window / time.Second)}
}

func (c *Cache) file(namespace, key string) (string, error) {
	if !filepath.IsLocal(filepath.FromSlash(namespace)) || !filepath.IsLocal(filepath.FromSlash(key)) {
		return "", fmt.Errorf("file: %q/%q is not a path inside the cache", namespace, key)
	}
	return filepath.Join(c.root, filepath.FromSlash(namespace), filepath.FromSlash(key)), nil
}

// Take 是读穿的。缺失、读不出或校验不通过的条目是一次未命中：这时 loader
// 在并发的调用方之间对每个条目只运行一次，其结果尽力而为地存入。每个调用方
// 得到一个私有的切片。
func (c *Cache) Take(ctx context.Context, namespace, key string, loader func() ([]byte, error)) ([]byte, error) {
	name, err := c.file(namespace, key)
	if err != nil {
		return nil, err
	}
	entry := namespace + "/" + key
	if data, ok := read(name, entry); ok {
		return data, nil
	}
	data, err := c.flight.Do(ctx, name, func() ([]byte, error) {
		data, err := loader()
		if err == nil {
			_ = c.write(name, entry, data) // 尽力而为
		}
		return data, err
	})
	if err != nil {
		return nil, err
	}
	return append([]byte(nil), data...), nil
}

// read 返回缓存文件 name 的内容，前提是它完整并且就是 entry 对应的那个文件。
// 命中一个修改时间比 touchAfter 更旧的文件时，把该时间设为现在：Sweep 依据的
// 就是这个时间，所以仍在被读取的文件不会被清扫掉。
func read(name, entry string) (data []byte, ok bool) {
	f, err := os.Open(name)
	if err != nil {
		return nil, false
	}
	defer f.Close()
	info, err := f.Stat()
	if err != nil || !info.Mode().IsRegular() {
		return nil, false
	}
	raw := make([]byte, info.Size())
	if _, err := io.ReadFull(f, raw); err != nil {
		return nil, false
	}
	if data, ok = unframe(raw, entry); ok && time.Since(info.ModTime()) > touchAfter {
		now := time.Now()
		_ = os.Chtimes(name, now, now)
	}
	return data, ok
}

// Set 把 data 写穿到缓存（写穿预热）。
func (c *Cache) Set(_ context.Context, namespace, key string, data []byte) error {
	name, err := c.file(namespace, key)
	if err != nil {
		return err
	}
	return c.write(name, namespace+"/"+key, data)
}

// write 先在条目所在的目录里腾出空间，再存入条目。修剪在前：磁盘写满时，正是
// 它让写入得以成功。早于窗口的快照根本不存入：请求它的读取方手里已有它的
// 字节，也不会再有人来要。
func (c *Cache) write(name, entry string, data []byte) error {
	if !c.trim(filepath.Dir(name), filepath.Base(name)) {
		return nil
	}
	tail := checksum(entry, data)
	return writeFile(name, false, data, tail[:])
}

const checksumLen = 4

var crc32c = crc32.MakeTable(crc32.Castagnoli)

// checksum 是 data 以 entry 之名存入时，缓存文件里跟在内容后面的东西。它既
// 覆盖内容，也覆盖条目名。
func checksum(entry string, data []byte) (tail [checksumLen]byte) {
	sum := crc32.Update(0, crc32c, []byte(entry))
	sum = crc32.Update(sum, crc32c, []byte{0})
	sum = crc32.Update(sum, crc32c, data)
	binary.BigEndian.PutUint32(tail[:], sum)
	return tail
}

// unframe 返回缓存文件的内容，前提是该文件完整并且就是 entry 对应的那个文件。
func unframe(raw []byte, entry string) (data []byte, ok bool) {
	if len(raw) < checksumLen {
		return nil, false
	}
	n := len(raw) - checksumLen
	data = raw[:n:n] // 限定了容量，这样往它后面 append 绝不会碰到校验和
	return data, [checksumLen]byte(raw[n:]) == checksum(entry, data)
}

// trim 删除 dir 里早于窗口的快照，窗口从 incoming 加入之后的最新快照往回
// 计算，并报告 incoming 是否在窗口之内。最新的快照是截止点最晚的那个。
// 只有名字像快照的文件参与：目录里的其他任何东西，包括下级 catalog 的
// 目录，都不去动。
func (c *Cache) trim(dir, incoming string) (store bool) {
	newest, isSnap := objkey.SnapOrder(incoming)
	if !isSnap {
		return true
	}
	entries, err := os.ReadDir(dir)
	if err != nil {
		return true // 还没有目录：没有可修剪的
	}
	stops := map[string]uint64{incoming: newest[0]}
	for _, e := range entries {
		if o, ok := objkey.SnapOrder(e.Name()); ok && e.Type().IsRegular() && e.Name() != incoming {
			stops[e.Name()] = o[0]
			newest[0] = max(newest[0], o[0])
		}
	}
	if newest[0] < c.window {
		return true // 窗口往回越过了时间的起点
	}
	oldest := newest[0] - c.window
	for name, stop := range stops {
		if stop < oldest && name != incoming {
			_ = os.Remove(filepath.Join(dir, name))
		}
	}
	return stops[incoming] >= oldest
}

// Sweep 删除根目录下修改时间距今超过 olderThan 的每个文件，并报告它删除了
// 多少个、剩下的条目共多少字节；olderThan <= 0 时它只做测量。这个时间是文件
// 被写入的时间，或者对仍在被读取的文件来说，最多比它最后一次命中早一小时；
// 所以 Sweep 删除的是已有 olderThan 减一小时没被读取的文件。年龄要用远大于
// 这一小时的值：一天、一周。要够到一个不再被写入也不再被读取的 catalog 的
// 文件，Sweep 是唯一的办法，所以长期存在的缓存时不时需要它；何时调用由程序
// 决定，例如每晚一次。它可以与读取方和写入方同时运行。遍历把每个文件访问
// 一次，所以它的开销随条目数增长。目录保留在原地。一个足够旧却删不掉的文件
// 仍然在那里，所以它被算进剩下的部分。已知并接受：读不了的目录被跳过，
// 里面的东西既不删除也不计数。Sweep 是给缓存做的日常清理：它做它能做的，
// 不因其余的而失败。
func (c *Cache) Sweep(ctx context.Context, olderThan time.Duration) (removed int, remaining int64, err error) {
	err = filepath.WalkDir(c.root, func(path string, d fs.DirEntry, walkErr error) error {
		if err := ctx.Err(); err != nil {
			return err
		}
		if walkErr != nil || d.IsDir() {
			return nil // 目录或文件在此期间消失了：无事可做
		}
		info, err := d.Info()
		if err != nil || !info.Mode().IsRegular() {
			return nil
		}
		if olderThan > 0 && time.Since(info.ModTime()) > olderThan {
			switch err := os.Remove(path); {
			case err == nil:
				removed++
				return nil
			case errors.Is(err, fs.ErrNotExist):
				return nil // 另一次清扫或某个写入方抢先了一步
			}
			// 它删不掉，所以仍然在那里，占着它的空间。
		}
		remaining += info.Size()
		return nil
	})
	return removed, remaining, err
}
