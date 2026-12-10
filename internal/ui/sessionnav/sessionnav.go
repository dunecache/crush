// Package sessionnav builds the session family (parents and children)
// from flat session data so later navigation can walk it.
//
// It is pure: no Bubble Tea, no styles, no I/O.
package sessionnav

import (
	"sort"
	"strings"

	"github.com/charmbracelet/crush/internal/session"
)

// HiddenPrefix marks internal sessions that navigation skips.
const HiddenPrefix = "title-"

// Node is one session in the family forest.
type Node struct {
	// ID is the session ID.
	ID string
	// Title is the session title.
	Title string
	// Parent is the parent session ID, or empty for a root.
	Parent string
	// Children lists child session IDs, visible and hidden, in
	// sorted order.
	Children []string
	// Hidden reports whether the session is internal and should
	// be skipped by navigation.
	Hidden bool
	// Depth counts all ancestors, hidden ones included. Roots
	// have depth 0.
	Depth int
}

// Forest is the session family plus a lookup by session ID.
type Forest struct {
	// Roots are the sessions with no parent, in sorted order.
	Roots []*Node
	// ByID indexes every node by session ID.
	ByID map[string]*Node
}

// Build assembles a forest from flat sessions.
//
// A copy of the input is sorted by (CreatedAt, ID); on duplicate
// IDs the first occurrence in that order wins. Sessions with an
// empty ID are skipped. A session whose parent is itself or is
// absent from the input becomes a root. A parent cycle is broken
// at its earliest node in sorted order, which is detached and
// promoted to a root. The input is never mutated.
func Build(sessions []session.Session) Forest {
	sorted := make([]session.Session, len(sessions))
	copy(sorted, sessions)
	sort.SliceStable(sorted, func(i, j int) bool {
		if sorted[i].CreatedAt != sorted[j].CreatedAt {
			return sorted[i].CreatedAt < sorted[j].CreatedAt
		}
		return sorted[i].ID < sorted[j].ID
	})

	byID := make(map[string]*Node, len(sorted))
	ordered := make([]*Node, 0, len(sorted))
	kept := make([]session.Session, 0, len(sorted))
	for _, s := range sorted {
		if s.ID == "" {
			continue
		}
		if _, seen := byID[s.ID]; seen {
			continue
		}
		node := &Node{
			ID:     s.ID,
			Title:  s.Title,
			Hidden: strings.HasPrefix(s.ID, HiddenPrefix),
		}
		byID[s.ID] = node
		ordered = append(ordered, node)
		kept = append(kept, s)
	}

	for i, s := range kept {
		node := ordered[i]
		parent, ok := byID[s.ParentSessionID]
		if !ok || parent == node {
			continue
		}
		node.Parent = parent.ID
		parent.Children = append(parent.Children, node.ID)
	}

	reachable := make(map[string]bool, len(ordered))
	markReachable := func(root *Node) {
		stack := []*Node{root}
		for len(stack) > 0 {
			n := stack[len(stack)-1]
			stack = stack[:len(stack)-1]
			if reachable[n.ID] {
				continue
			}
			reachable[n.ID] = true
			for _, childID := range n.Children {
				if child, ok := byID[childID]; ok {
					stack = append(stack, child)
				}
			}
		}
	}
	for _, n := range ordered {
		if n.Parent == "" {
			markReachable(n)
		}
	}
	// Any node still unreachable sits in, or below, a parent
	// cycle. Break each cycle at its earliest node by detaching
	// it and promoting it to a root.
	for _, n := range ordered {
		if reachable[n.ID] {
			continue
		}
		if n.Parent != "" {
			if parent, ok := byID[n.Parent]; ok {
				parent.Children = removeString(
					parent.Children, n.ID,
				)
			}
			n.Parent = ""
		}
		markReachable(n)
	}

	var roots []*Node
	for _, n := range ordered {
		if n.Parent == "" {
			roots = append(roots, n)
		}
	}
	var setDepth func(n *Node, depth int)
	setDepth = func(n *Node, depth int) {
		n.Depth = depth
		for _, childID := range n.Children {
			if child, ok := byID[childID]; ok {
				setDepth(child, depth+1)
			}
		}
	}
	for _, root := range roots {
		setDepth(root, 0)
	}

	return Forest{Roots: roots, ByID: byID}
}

// removeString returns ids without target, preserving the order
// of the remaining entries.
func removeString(ids []string, target string) []string {
	kept := ids[:0]
	for _, id := range ids {
		if id != target {
			kept = append(kept, id)
		}
	}
	return kept
}

// Path returns the visible root-to-node chain for id, deepest
// last. Hidden ancestors are filtered out. It returns nil for an
// unknown id and never loops on a cycle.
func (f Forest) Path(id string) []string {
	node, ok := f.ByID[id]
	if !ok || node == nil {
		return nil
	}
	var rev []string
	visited := map[string]bool{id: true}
	for cur := node; cur != nil; {
		if !cur.Hidden {
			rev = append(rev, cur.ID)
		}
		if cur.Parent == "" || visited[cur.Parent] {
			break
		}
		parent, ok := f.ByID[cur.Parent]
		if !ok || parent == nil {
			break
		}
		visited[cur.Parent] = true
		cur = parent
	}
	for i, j := 0, len(rev)-1; i < j; i, j = i+1, j-1 {
		rev[i], rev[j] = rev[j], rev[i]
	}
	return rev
}

// Siblings returns the visible siblings of id, including id
// itself, in sorted order. It returns nil when id is a root, a
// hidden session, or unknown.
func (f Forest) Siblings(id string) []string {
	node, ok := f.ByID[id]
	if !ok || node == nil || node.Hidden || node.Parent == "" {
		return nil
	}
	parent, ok := f.ByID[node.Parent]
	if !ok || parent == nil {
		return nil
	}
	var out []string
	for _, childID := range parent.Children {
		child, ok := f.ByID[childID]
		if !ok || child == nil || child.Hidden {
			continue
		}
		out = append(out, child.ID)
	}
	return out
}

// SiblingShift returns the next (dir > 0) or previous (dir < 0)
// visible sibling of id. It never wraps: at either edge it
// returns ("", false). It also returns false for roots, hidden
// sessions, unknown ids, and dir == 0.
func (f Forest) SiblingShift(id string, dir int) (string, bool) {
	if dir == 0 {
		return "", false
	}
	sibs := f.Siblings(id)
	if len(sibs) == 0 {
		return "", false
	}
	idx := -1
	for i, sib := range sibs {
		if sib == id {
			idx = i
			break
		}
	}
	if idx < 0 {
		return "", false
	}
	step := 1
	if dir < 0 {
		step = -1
	}
	next := idx + step
	if next < 0 || next >= len(sibs) {
		return "", false
	}
	return sibs[next], true
}

// Ancestor returns the nearest visible ancestor of id, walking
// past hidden parents. It returns false at a root, when every
// ancestor is hidden, or for an unknown id.
func (f Forest) Ancestor(id string) (string, bool) {
	node, ok := f.ByID[id]
	if !ok || node == nil {
		return "", false
	}
	visited := map[string]bool{id: true}
	for cur := node; cur.Parent != ""; {
		if visited[cur.Parent] {
			break
		}
		parent, ok := f.ByID[cur.Parent]
		if !ok || parent == nil {
			break
		}
		visited[cur.Parent] = true
		if !parent.Hidden {
			return parent.ID, true
		}
		cur = parent
	}
	return "", false
}

// Root returns the top of Path(id): the highest visible ancestor
// of id, or id itself when it is a visible root.
func (f Forest) Root(id string) (string, bool) {
	path := f.Path(id)
	if len(path) == 0 {
		return "", false
	}
	return path[0], true
}

// VisibleDescendants returns the pre-order visible IDs in the
// subtree rooted at root, including root itself. Hidden nodes
// and their subtrees are skipped. It returns nil for an unknown
// or hidden root.
func (f Forest) VisibleDescendants(root string) []string {
	node, ok := f.ByID[root]
	if !ok || node == nil {
		return nil
	}
	var out []string
	visited := make(map[string]bool)
	var walk func(n *Node)
	walk = func(n *Node) {
		if n == nil || n.Hidden || visited[n.ID] {
			return
		}
		visited[n.ID] = true
		out = append(out, n.ID)
		for _, childID := range n.Children {
			if child, ok := f.ByID[childID]; ok {
				walk(child)
			}
		}
	}
	walk(node)
	return out
}
