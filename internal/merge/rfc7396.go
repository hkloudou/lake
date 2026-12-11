package merge

import "bytes"

// patch merges a JSON Merge Patch into the value. It is MergePatch as
// RFC 7396 defines it (section 2), line for line:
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
// A patch that is not an object replaces the value and is kept as it was
// written: an array stays whole, the nulls inside it included.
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
