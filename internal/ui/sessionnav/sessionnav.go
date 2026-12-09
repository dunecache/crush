// Package sessionnav builds the session family used for navigation.
//
// Build links every session to its parent session and orders children
// and roots by creation time, then by ID. Internal title sessions,
// whose IDs carry the hiddenPrefix, stay in the forest but never
// appear in the derived views: Path omits them, Siblings lists only
// visible sessions, VisibleDescendants walks through them to reach
// visible descendants, and Ancestor skips them. Malformed parent
// links are repaired instead of looping: a missing or self parent
// makes the node a root, and a parent cycle is broken at its lowest
// ID, which is promoted to a root and keeps its children while the
// remaining cycle members stay its children.
package sessionnav

import (
	"cmp"
	"slices"
	"strings"

	"github.com/charmbracelet/crush/internal/session"
)

// hiddenPrefix marks internal title sessions that navigation hides.
const hiddenPrefix = "title-"

// Node is one session in the family forest.
type Node struct {
	// ID is the session ID.
	ID string
	// Title is the session title from the input.
	Title string
	// Parent is the parent session ID, or empty for a root.
	Parent string
	// Children lists the visible child session IDs in order.
	Children []string
	// Hidden reports whether the session is an internal title session.
	Hidden bool
	// Depth is 0 for a root and parent depth plus one otherwise.
	Depth int

	// createdAt orders siblings and roots.
	createdAt int64
}

// Forest is the session family plus a lookup by session ID.
type Forest struct {
	// Roots lists the parentless nodes in order.
	Roots []*Node
	// ByID indexes every node by session ID, hidden nodes included.
	ByID map[string]*Node
}

// Build assembles the session family from a flat session list.
//
// Sessions with an empty ID are skipped, and a duplicate ID keeps its
// first occurrence. Sibling and root order is creation time, then ID,
// applied after parent cycles are broken. The input is not mutated.
func Build(sessions []session.Session) Forest {
	byID := make(map[string]*Node, len(sessions))
	// childrenOf holds every child ID by parent ID, hidden included,
	// while the forest is assembled. It becomes the visible-only
	// Children lists once ordering and cycle breaking are done.
	childrenOf := make(map[string][]string, len(sessions))
	var ordered []*Node
	// kept[i] is the node for sessions[i], or nil when the session was
	// skipped as empty or a duplicate.
	kept := make([]*Node, len(sessions))

	for i, s := range sessions {
		if s.ID == "" {
			continue
		}
		if _, seen := byID[s.ID]; seen {
			continue
		}
		node := &Node{
			ID:        s.ID,
			Title:     s.Title,
			Hidden:    strings.HasPrefix(s.ID, hiddenPrefix),
			createdAt: s.CreatedAt,
		}
		byID[s.ID] = node
		ordered = append(ordered, node)
		kept[i] = node
	}

	for i, s := range sessions {
		node := kept[i]
		if node == nil {
			continue
		}
		parentID := s.ParentSessionID
		if parentID == "" || parentID == s.ID {
			continue
		}
		if _, ok := byID[parentID]; !ok {
			continue
		}
		node.Parent = parentID
		childrenOf[parentID] = append(childrenOf[parentID], node.ID)
	}

	reachable := make(map[string]bool, len(byID))
	markReachable := func(rootID string) {
		stack := []string{rootID}
		for len(stack) > 0 {
			id := stack[len(stack)-1]
			stack = stack[:len(stack)-1]
			if reachable[id] {
				continue
			}
			reachable[id] = true
			stack = append(stack, childrenOf[id]...)
		}
	}
	for _, n := range ordered {
		if n.Parent == "" {
			markReachable(n.ID)
		}
	}

	sortedIDs := make([]string, 0, len(byID))
	for id := range byID {
		sortedIDs = append(sortedIDs, id)
	}
	slices.Sort(sortedIDs)

	// Any node still unreachable sits in, or below, a parent cycle.
	// Break each cycle at its lowest ID by detaching it as a root.
	for {
		start := ""
		for _, id := range sortedIDs {
			if !reachable[id] {
				start = id
				break
			}
		}
		if start == "" {
			break
		}
		// Follow parents from start until a node repeats. The
		// repeated segment is a cycle, and every unreachable chain
		// ends in one.
		index := make(map[string]int)
		var chain []string
		broke := false
		for cur := start; cur != ""; {
			if pos, seen := index[cur]; seen {
				cycle := chain[pos:]
				lowest := cycle[0]
				for _, id := range cycle[1:] {
					if id < lowest {
						lowest = id
					}
				}
				node := byID[lowest]
				if node.Parent != "" {
					childrenOf[node.Parent] = removeID(
						childrenOf[node.Parent], lowest)
					node.Parent = ""
				}
				markReachable(lowest)
				broke = true
				break
			}
			index[cur] = len(chain)
			chain = append(chain, cur)
			cur = byID[cur].Parent
		}
		if !broke {
			// Defensive guard: an unreachable chain should always
			// cycle, but never loop forever on a malformed forest.
			node := byID[start]
			if node.Parent != "" {
				childrenOf[node.Parent] = removeID(
					childrenOf[node.Parent], start)
				node.Parent = ""
			}
			markReachable(start)
		}
	}

	for _, kids := range childrenOf {
		sortByCreation(byID, kids)
	}
	for id, node := range byID {
		kids := childrenOf[id]
		if len(kids) == 0 {
			continue
		}
		visible := make([]string, 0, len(kids))
		for _, kid := range kids {
			if !byID[kid].Hidden {
				visible = append(visible, kid)
			}
		}
		if len(visible) > 0 {
			node.Children = visible
		}
	}

	var roots []*Node
	for _, n := range byID {
		if n.Parent == "" {
			roots = append(roots, n)
		}
	}
	slices.SortFunc(roots, func(a, b *Node) int {
		if c := cmp.Compare(a.createdAt, b.createdAt); c != 0 {
			return c
		}
		return cmp.Compare(a.ID, b.ID)
	})

	type frame struct {
		id    string
		depth int
	}
	for _, root := range roots {
		stack := []frame{{id: root.ID, depth: 0}}
		for len(stack) > 0 {
			top := stack[len(stack)-1]
			stack = stack[:len(stack)-1]
			byID[top.id].Depth = top.depth
			for _, kid := range childrenOf[top.id] {
				stack = append(stack, frame{id: kid, depth: top.depth + 1})
			}
		}
	}

	return Forest{Roots: roots, ByID: byID}
}

// Path returns the root-first chain of visible sessions down to id.
//
// Hidden sessions never appear. A visible session directly below a
// hidden one is left out as well, but the walk continues to the
// visible ancestors above the hidden session. It returns nil for an
// unknown or empty ID.
func (f Forest) Path(id string) []string {
	if id == "" {
		return nil
	}
	node, ok := f.ByID[id]
	if !ok || node == nil {
		return nil
	}
	var rev []string
	seen := make(map[string]bool)
	for cur := node; cur != nil; {
		if seen[cur.ID] {
			break
		}
		seen[cur.ID] = true
		if !cur.Hidden && !f.parentHidden(cur) {
			rev = append(rev, cur.ID)
		}
		if cur.Parent == "" {
			break
		}
		parent, ok := f.ByID[cur.Parent]
		if !ok || parent == nil {
			break
		}
		cur = parent
	}
	if len(rev) == 0 {
		return nil
	}
	slices.Reverse(rev)
	return rev
}

// Siblings returns the visible siblings of id in order, id included
// when id is visible.
//
// It returns nil for a root or unknown node, and when id is the only
// visible child of its parent.
func (f Forest) Siblings(id string) []string {
	node, ok := f.ByID[id]
	if !ok || node == nil || node.Parent == "" {
		return nil
	}
	parent, ok := f.ByID[node.Parent]
	if !ok || parent == nil {
		return nil
	}
	var out []string
	for _, kid := range parent.Children {
		child, ok := f.ByID[kid]
		if !ok || child == nil || child.Hidden {
			continue
		}
		out = append(out, kid)
	}
	if len(out) < 2 {
		return nil
	}
	return out
}

// SiblingShift returns the next visible sibling of id for dir >= 0
// and the previous one for dir < 0, wrapping at both ends.
//
// It returns ("", false) when id is unknown, is a root, or has no
// siblings.
func (f Forest) SiblingShift(id string, dir int) (string, bool) {
	sibs := f.Siblings(id)
	if len(sibs) == 0 {
		return "", false
	}
	step := 1
	if dir < 0 {
		step = -1
	}
	if idx := slices.Index(sibs, id); idx >= 0 {
		j := (idx + step) % len(sibs)
		if j < 0 {
			j += len(sibs)
		}
		return sibs[j], true
	}
	// id is hidden, so it is not among its visible siblings. Step
	// through the full sibling order to the next visible session.
	node := f.ByID[id]
	full := f.childrenIndex()[node.Parent]
	idx := slices.Index(full, id)
	if idx < 0 {
		if step > 0 {
			return sibs[0], true
		}
		return sibs[len(sibs)-1], true
	}
	n := len(full)
	for k := 1; k <= n; k++ {
		j := (idx + step*k) % n
		if j < 0 {
			j += n
		}
		if cand := f.ByID[full[j]]; cand != nil && !cand.Hidden {
			return full[j], true
		}
	}
	return "", false
}

// Ancestor returns the nearest visible ancestor of id.
//
// It returns ("", false) for an unknown node, a root, or a chain with
// no visible ancestor. A hidden node reports its own nearest visible
// ancestor.
func (f Forest) Ancestor(id string) (string, bool) {
	node, ok := f.ByID[id]
	if !ok || node == nil {
		return "", false
	}
	seen := map[string]bool{id: true}
	for pid := node.Parent; pid != ""; {
		parent, ok := f.ByID[pid]
		if !ok || parent == nil || seen[pid] {
			break
		}
		seen[pid] = true
		if !parent.Hidden {
			return pid, true
		}
		pid = parent.Parent
	}
	return "", false
}

// VisibleDescendants returns the visible descendants of root in
// pre-order, parents before children and siblings in order.
//
// The walk descends through hidden sessions, so their visible
// descendants list under the nearest visible ancestor. It returns nil
// for a hidden or unknown root, and when root has no visible
// descendants.
func (f Forest) VisibleDescendants(root string) []string {
	node, ok := f.ByID[root]
	if !ok || node == nil || node.Hidden {
		return nil
	}
	index := f.childrenIndex()
	var out []string
	seen := map[string]bool{root: true}
	var walk func(parentID string)
	walk = func(parentID string) {
		for _, kid := range index[parentID] {
			if seen[kid] {
				continue
			}
			seen[kid] = true
			if child := f.ByID[kid]; child != nil && !child.Hidden {
				out = append(out, kid)
			}
			walk(kid)
		}
	}
	walk(root)
	if len(out) == 0 {
		return nil
	}
	return out
}

// parentHidden reports whether node's parent exists and is hidden.
func (f Forest) parentHidden(n *Node) bool {
	if n.Parent == "" {
		return false
	}
	parent, ok := f.ByID[n.Parent]
	return ok && parent != nil && parent.Hidden
}

// childrenIndex groups every child ID by parent ID in sibling order.
func (f Forest) childrenIndex() map[string][]string {
	index := make(map[string][]string, len(f.ByID))
	for id, n := range f.ByID {
		if n == nil || n.Parent == "" {
			continue
		}
		index[n.Parent] = append(index[n.Parent], id)
	}
	for _, kids := range index {
		sortByCreation(f.ByID, kids)
	}
	return index
}

// sortByCreation orders session IDs by creation time, then ID.
func sortByCreation(byID map[string]*Node, ids []string) {
	slices.SortFunc(ids, func(a, b string) int {
		na, nb := byID[a], byID[b]
		if c := cmp.Compare(na.createdAt, nb.createdAt); c != 0 {
			return c
		}
		return cmp.Compare(a, b)
	})
}

// removeID returns ids without id.
func removeID(ids []string, id string) []string {
	kept := ids[:0]
	for _, v := range ids {
		if v != id {
			kept = append(kept, v)
		}
	}
	return kept
}
