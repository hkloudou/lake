package merge

import "bytes"

// patch 把一份 JSON Merge Patch 合并进这个值。它就是 RFC 7396（第 2 节）
// 定义的 MergePatch，逐行对应：
//
//	define MergePatch(Target, Patch):
//	  if Patch is an Object:
//	    if Target is not an Object:
//	      Target = {} # Ignore the contents and set it to an empty Object
//	    for each Name/Value pair in Patch:
//	      if Value is null:
//	        if Name exists in Target:
//	          remove the Name/Value pair from Target
//	      else:
//	        Target[Name] = MergePatch(Target[Name], Value)
//	    return Target
//	  else:
//	    return Patch
//
// 不是对象的补丁会替换这个值，并按写入时的原样保留：数组保持完整，里面的
// null 也包括在内。
func (n *node) patch(patch []byte) error {
	if patch[0] != '{' {
		*n = node{raw: patch}
		return nil
	}
	if err := n.open(); err != nil {
		return err
	}
	return eachMember(patch, func(name string, value []byte) error {
		if bytes.Equal(value, null) {
			n.remove(name)
			return nil
		}
		return n.member(name).patch(value)
	})
}
