package model

import (
	"strings"

	"github.com/charmbracelet/x/ansi"
)

// breadcrumbLabel names the way back from a subagent session: the parent
// for a first-level child, or the whole visible chain for deeper ones.
// It is empty at a root and whenever the session family is not loaded,
// so a missing parent never renders a dead back path.
func (m *UI) breadcrumbLabel() string {
	if m.session == nil {
		return ""
	}
	forest := m.sessionForest()
	path := forest.Path(m.session.ID)
	if len(path) < 2 {
		return ""
	}
	titles := make([]string, 0, len(path))
	for _, id := range path {
		title := id
		if node := forest.ByID[id]; node != nil && node.Title != "" {
			title = node.Title
		}
		titles = append(titles, title)
	}
	if len(titles) == 2 {
		return "← parent · " + titles[0]
	}
	return "← " + strings.Join(titles, " › ")
}

// renderBreadcrumb draws breadcrumbLabel on one line, with the arrow in
// the accent style and the chain dimmed. It renders nothing below 44
// columns, where the back path lives on the picker and the alt+up key
// instead of a truncated label. A chain too wide for the pane keeps its
// tail: the current session is the part the user came for.
func (m *UI) renderBreadcrumb(width int) string {
	if width < 44 {
		return ""
	}
	label := m.breadcrumbLabel()
	if label == "" {
		return ""
	}
	label = truncateBreadcrumbLabel(label, width)
	t := m.com.Styles
	var rendered string
	if strings.HasPrefix(label, "← ") {
		rest := strings.TrimPrefix(label, "← ")
		rendered = t.Initialize.Accent.Render("←") + " " +
			t.Resource.RowDescBase.Foreground(t.Resource.DefaultDescFg).Render(rest)
	} else {
		rendered = t.Resource.RowDescBase.Foreground(t.Resource.DefaultDescFg).Render(label)
	}
	return ansi.Truncate(rendered, width, "…")
}

// truncateBreadcrumbLabel shortens an over-wide label from the left when
// it is a chain, keeping the last segments that fit. Single labels fall
// through to the right truncation in renderBreadcrumb.
func truncateBreadcrumbLabel(label string, width int) string {
	if ansi.StringWidth(label) <= width {
		return label
	}
	parts := strings.Split(label, " › ")
	if len(parts) < 3 {
		return label
	}
	kept := ""
	for i := len(parts) - 1; i >= 0; i-- {
		candidate := parts[i]
		if kept != "" {
			candidate += " › " + kept
		}
		if ansi.StringWidth("… "+candidate) > width {
			break
		}
		kept = candidate
	}
	if kept == "" {
		return label
	}
	return "… " + kept
}
