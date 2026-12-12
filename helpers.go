package lake

import (
	"context"
	"encoding/json"
	"errors"
)

var errNoList = errors.New("lake: Read requires a ListResult from List/BatchList")

// ReadBytes 以原始 JSON 字节返回合并后的文档。
func ReadBytes(ctx context.Context, list *ListResult) ([]byte, error) {
	if list == nil || list.client == nil {
		return nil, errNoList
	}
	return list.client.readData(ctx, list)
}

// ReadString 以 JSON 字符串返回合并后的文档。
func ReadString(ctx context.Context, list *ListResult) (string, error) {
	data, err := ReadBytes(ctx, list)
	return string(data), err
}

// ReadMap 返回合并后的文档，解析为 map[string]any。
func ReadMap(ctx context.Context, list *ListResult) (map[string]any, error) {
	out, err := Read[map[string]any](ctx, list)
	if err != nil {
		return nil, err
	}
	return *out, nil
}

// Read 返回合并后的文档，反序列化为一个 T。
func Read[T any](ctx context.Context, list *ListResult) (*T, error) {
	data, err := ReadBytes(ctx, list)
	if err != nil {
		return nil, err
	}
	var v T
	if err := json.Unmarshal(data, &v); err != nil {
		return nil, err
	}
	return &v, nil
}
