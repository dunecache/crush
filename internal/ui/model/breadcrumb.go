package model

import (
	"strings"

	"github.com/charmbracelet/x/ansi"
)

// breadcrumbMinWidth is the narrowest main width that earns a
// breadcrumb row.
const breadcrumbMinWidth = 44

// breadcrumbChain returns the ancestor titles for the current
// session, root first and parent last. It returns nil when there
// is no session, the session list has not loaded, or the current
// session is a root.
func (m *UI) breadcrumbChain() []string {
	if m.session == nil || !m.sessionsLoaded {
		return nil
	}
	forest := m.sessionForest()
	path := forest.Path(m.session.ID)
	if len(path) < 2 {
		return nil
	}
	chain := make([]string, 0, len(path)-1)
	for _, id := range path[:len(path)-1] {
		title := id
		if node, ok := forest.ByID[id]; ok && node != nil &&
			node.Title != "" {
			title = node.Title
		}
		chain = append(chain, title)
	}
	return chain
}

// breadcrumbLabel builds the ancestor breadcrumb for the current
// session. It returns an empty string at a root, before the
// session list loads, or when there is no session.
func (m *UI) breadcrumbLabel() string {
	chain := m.breadcrumbChain()
	if len(chain) == 0 {
		return ""
	}
	return "← " + strings.Join(chain, " › ")
}

// renderBreadcrumb renders the breadcrumb label styled for the
// transcript header at the given width. It returns an empty
// string when there is no breadcrumb or the width is below
// breadcrumbMinWidth. Leading ancestors are dropped until the
// label fits, and a lone parent that still overflows is
// truncated, so the result never exceeds the given width.
func (m *UI) renderBreadcrumb(width int) string {
	if width < breadcrumbMinWidth {
		return ""
	}
	chain := m.breadcrumbChain()
	if len(chain) == 0 {
		return ""
	}
	label := "← " + strings.Join(chain, " › ")
	for len(chain) > 1 && ansi.StringWidth(label) > width {
		chain = chain[1:]
		label = "← " + strings.Join(chain, " › ")
	}
	if ansi.StringWidth(label) > width {
		label = ansi.Truncate(label, width, "…")
	}
	if m.com == nil || m.com.Styles == nil {
		return label
	}
	t := m.com.Styles
	return t.Resource.RowDescBase.
		Foreground(t.Resource.DefaultDescFg).Render(label)
}
