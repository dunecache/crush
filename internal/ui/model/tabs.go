package model

import (
	"fmt"
	"image"
	"slices"
	"strings"

	"charm.land/bubbles/v2/key"
	tea "charm.land/bubbletea/v2"
	"github.com/charmbracelet/crush/internal/ui/util"
	"github.com/charmbracelet/x/ansi"
)

// closedTabsCap bounds how many closed tabs ctrl+shift+t can restore.
const closedTabsCap = 10

// sessionTabsCap bounds the strip syncActiveTab grows by visit order:
// the oldest non-viewed tab is evicted past it instead of accumulating
// every session the UI ever loads.
const sessionTabsCap = 12

// clampActiveTab returns activeSessionTab bounded inside the tab slice.
// It does not assign: render paths call it every frame, and a view must
// never mutate the model. Callers that need the marker moved assign the
// result themselves.
func (m *UI) clampActiveTab() int {
	if len(m.sessionTabs) == 0 {
		return 0
	}
	return max(0, min(m.activeSessionTab, len(m.sessionTabs)-1))
}

// syncActiveTab makes the viewed session the active tab, appending it
// in visit order when it is new. It runs on every session load, so the
// strip follows dialog loads and history steps without truncating
// anything.
func (m *UI) syncActiveTab() {
	if m.session == nil || m.session.ID == "" {
		return
	}
	if idx := slices.Index(m.sessionTabs, m.session.ID); idx >= 0 {
		m.activeSessionTab = idx
		return
	}
	m.sessionTabs = append(m.sessionTabs, m.session.ID)
	for len(m.sessionTabs) > sessionTabsCap {
		evict := slices.IndexFunc(m.sessionTabs, func(id string) bool {
			return id != m.session.ID
		})
		if evict < 0 {
			break
		}
		m.sessionTabs = slices.Delete(m.sessionTabs, evict, evict+1)
	}
	m.activeSessionTab = slices.Index(m.sessionTabs, m.session.ID)
}

// activeTabIndex resolves the tab to highlight: the viewed session when
// it has a tab, otherwise the clamped active index.
func (m *UI) activeTabIndex() int {
	if m.session != nil {
		if idx := slices.Index(m.sessionTabs, m.session.ID); idx >= 0 {
			return idx
		}
	}
	return m.clampActiveTab()
}

// activateSessionTab highlights a tab and loads its session.
func (m *UI) activateSessionTab(idx int) tea.Cmd {
	if idx < 0 || idx >= len(m.sessionTabs) {
		return nil
	}
	m.activeSessionTab = idx
	return m.navigateToSession(m.sessionTabs[idx])
}

// openSessionTab activates an existing tab, or opens a new one after
// the active tab — closing every tab past it, like a browser opening a
// link from the current page.
func (m *UI) openSessionTab(id string) tea.Cmd {
	if id == "" || m.session == nil {
		return nil
	}
	if idx := slices.Index(m.sessionTabs, id); idx >= 0 {
		return m.activateSessionTab(idx)
	}
	if len(m.sessionTabs) == 0 {
		m.sessionTabs = []string{id}
		m.activeSessionTab = 0
		return m.navigateToSession(id)
	}
	active := m.clampActiveTab()
	m.sessionTabs = append(m.sessionTabs[:active+1], id)
	m.activeSessionTab = len(m.sessionTabs) - 1
	return m.navigateToSession(id)
}

// closeSessionTab removes a tab and remembers it for reopening. Closing
// the active tab activates its predecessor and loads it; closing any
// other tab only renumbers.
func (m *UI) closeSessionTab(id string) tea.Cmd {
	idx := slices.Index(m.sessionTabs, id)
	if idx < 0 {
		return nil
	}
	active := m.clampActiveTab()
	wasActive := idx == active
	m.closedSessionTabs = append(m.closedSessionTabs, id)
	if len(m.closedSessionTabs) > closedTabsCap {
		m.closedSessionTabs = m.closedSessionTabs[len(m.closedSessionTabs)-closedTabsCap:]
	}
	m.sessionTabs = slices.Delete(m.sessionTabs, idx, idx+1)
	if len(m.sessionTabs) == 0 {
		m.activeSessionTab = 0
		return nil
	}
	if idx < active {
		m.activeSessionTab = active - 1
		return nil
	}
	if !wasActive {
		m.activeSessionTab = active
		return nil
	}
	if idx > 0 {
		m.activeSessionTab = idx - 1
	} else {
		m.activeSessionTab = 0
	}
	return m.navigateToSession(m.sessionTabs[m.activeSessionTab])
}

// cycleSessionTab moves activation one tab in either direction,
// wrapping at both ends, and loads the newly active session. With no
// tabs it seeds the strip with the viewed session.
func (m *UI) cycleSessionTab(dir int) tea.Cmd {
	if len(m.sessionTabs) == 0 {
		m.syncActiveTab()
		return nil
	}
	if len(m.sessionTabs) == 1 {
		m.activeSessionTab = 0
		return nil
	}
	step := 1
	if dir < 0 {
		step = -1
	}
	next := (m.clampActiveTab() + step) % len(m.sessionTabs)
	if next < 0 {
		next += len(m.sessionTabs)
	}
	return m.activateSessionTab(next)
}

// reopenSessionTab pops the newest closed tab, reporting false when
// nothing was closed.
func (m *UI) reopenSessionTab() (string, bool) {
	if len(m.closedSessionTabs) == 0 {
		return "", false
	}
	id := m.closedSessionTabs[len(m.closedSessionTabs)-1]
	m.closedSessionTabs = m.closedSessionTabs[:len(m.closedSessionTabs)-1]
	return id, true
}

// reopenClosedTab restores the newest closed tab at the end of the
// strip and loads it.
func (m *UI) reopenClosedTab() tea.Cmd {
	id, ok := m.reopenSessionTab()
	if !ok {
		return nil
	}
	if idx := slices.Index(m.sessionTabs, id); idx >= 0 {
		return m.activateSessionTab(idx)
	}
	m.sessionTabs = append(m.sessionTabs, id)
	return m.activateSessionTab(len(m.sessionTabs) - 1)
}

// handleSessionDeletedEvent drops a deleted session's tab without
// remembering it for reopening: the session no longer exists. When the
// deleted session is the one being viewed, the neighbor tab loads;
// otherwise navigation stays put and the existing deleted-session
// handling owns any replacement session.
func (m *UI) handleSessionDeletedEvent(id string) tea.Cmd {
	idx := slices.Index(m.sessionTabs, id)
	if idx < 0 {
		return nil
	}
	viewedDeleted := m.session != nil && m.session.ID == id
	wasActive := idx == m.activeSessionTab
	m.sessionTabs = slices.Delete(m.sessionTabs, idx, idx+1)
	if len(m.sessionTabs) == 0 {
		m.activeSessionTab = 0
		return nil
	}
	switch {
	case !wasActive && idx < m.activeSessionTab:
		m.activeSessionTab--
		return nil
	case !wasActive:
		return nil
	case !viewedDeleted:
		// The active marker pointed at a tab that is not the viewed
		// session; resync it to the viewed session so the marker, the
		// highlight, and the next ctrl+w all agree.
		m.syncActiveTab()
		return nil
	default:
		if idx > 0 {
			m.activeSessionTab = idx - 1
		} else {
			m.activeSessionTab = 0
		}
		return m.navigateToSession(m.sessionTabs[m.activeSessionTab])
	}
}

// tabSelections picks which tab indices fit a pane of the given width:
// at most width/10 labels, always including the active one, earliest
// first otherwise. Overflow counts the tabs left out.
func tabSelections(ids []string, active, width int) (chosen []int, overflow int) {
	if len(ids) == 0 {
		return nil, 0
	}
	maxLabels := width / 10
	if maxLabels < 1 {
		maxLabels = 1
	}
	if len(ids) <= maxLabels {
		chosen = make([]int, len(ids))
		for i := range ids {
			chosen[i] = i
		}
		return chosen, 0
	}
	active = max(0, min(active, len(ids)-1))
	picked := map[int]bool{active: true}
	for i := 0; i < len(ids) && len(picked) < maxLabels-1; i++ {
		picked[i] = true
	}
	for i := range ids {
		if picked[i] {
			chosen = append(chosen, i)
		}
	}
	return chosen, len(ids) - len(chosen)
}

// tabLabels renders the display labels for the chosen tabs, with a
// trailing "+N" segment when tabs were collapsed away.
func tabLabels(ids []string, titles map[string]string, active, width int) []string {
	chosen, overflow := tabSelections(ids, active, width)
	labels := make([]string, 0, len(chosen)+1)
	for _, idx := range chosen {
		label := titles[ids[idx]]
		if label == "" {
			label = ids[idx]
		}
		labels = append(labels, label)
	}
	if overflow > 0 && width >= 20 {
		labels = append(labels, fmt.Sprintf("+%d", overflow))
	}
	return labels
}

// sessionTabTitles indexes loaded session titles by ID.
func (m *UI) sessionTabTitles() map[string]string {
	titles := make(map[string]string, len(m.allSessions))
	for _, s := range m.allSessions {
		titles[s.ID] = s.Title
	}
	return titles
}

// tabHit is one rendered tab segment's horizontal span, relative to
// the strip's left edge. idx is the session-tab index it activates, or
// -1 for the trailing new-session affordance.
type tabHit struct {
	idx        int
	start, end int
}

// visibleTabIDs mirrors the id resolution in renderSessionTabsWithAction:
// the viewed session stands in when no tab has been seeded yet.
func (m *UI) visibleTabIDs() []string {
	if len(m.sessionTabs) > 0 {
		return m.sessionTabs
	}
	if m.hasSession() {
		return []string{m.session.ID}
	}
	return nil
}

// tabStripAction reports whether the trailing action affordance renders
// for the current state, mirroring the draw paths.
func (m *UI) tabStripAction() string {
	switch m.state {
	case uiChat:
		return "+"
	case uiLanding, uiOnboarding:
		return "+ New session"
	default:
		return ""
	}
}

// tabHits recomputes the rendered segments' spans for a strip of the
// given width, mirroring renderSessionTabsWithAction's segmentation so
// hit testing agrees with what was drawn. Segments are clipped to the
// strip width; the action affordance starts one cell past the last
// segment's trailing rule.
func (m *UI) tabHits(width int) []tabHit {
	ids := m.visibleTabIDs()
	if width < 44 || len(ids) == 0 {
		return nil
	}
	action := m.tabStripAction()
	stripWidth := width
	if action != "" {
		stripWidth -= ansi.StringWidth(action) + 1
	}
	if stripWidth < 20 {
		return nil
	}
	chosen, overflow := tabSelections(ids, m.activeTabIndex(), stripWidth)
	n := len(chosen)
	if overflow > 0 {
		n++
	}
	if n == 0 {
		return nil
	}
	available := stripWidth - (n + 1)
	if available < n {
		return nil
	}
	base := available / n
	extra := available % n
	hits := make([]tabHit, 0, n+1)
	x := 1 // leading rule
	for i := range n {
		segWidth := base
		if i < extra {
			segWidth++
		}
		if segWidth-2 < 1 {
			return nil
		}
		idx := -1
		if i < len(chosen) {
			idx = chosen[i]
		}
		hits = append(hits, tabHit{idx: idx, start: x, end: x + segWidth - 1})
		x += segWidth
	}
	if action != "" {
		hits = append(hits, tabHit{idx: -1, start: x + 1, end: x + ansi.StringWidth(action)})
	}
	for i := range hits {
		hits[i].start = min(hits[i].start, width-1)
		hits[i].end = min(hits[i].end, width-1)
	}
	return hits
}

// handleTabStripClick activates the tab (or the new-session affordance)
// under a click inside the tab strip rect. It reports whether the
// click was consumed, plus the command to run.
func (m *UI) handleTabStripClick(msg tea.MouseClickMsg) (bool, tea.Cmd) {
	if msg.Button != tea.MouseLeft {
		return false, nil
	}
	if m.layout.tabs.Dy() == 0 || !image.Pt(msg.X, msg.Y).In(m.layout.tabs) {
		return false, nil
	}
	relX := msg.X - m.layout.tabs.Min.X
	for _, hit := range m.tabHits(m.layout.tabs.Dx()) {
		if relX < hit.start || relX > hit.end {
			continue
		}
		if hit.idx < 0 {
			if m.isAgentBusy() {
				return true, util.ReportWarn("Agent is busy, please wait before starting a new session...")
			}
			return true, m.newSession()
		}
		if hit.idx == m.activeTabIndex() && m.hasSession() {
			return true, nil
		}
		return true, m.activateSessionTab(hit.idx)
	}
	// Inside the strip but on no segment (the leading rule or a gap):
	// still consume the click so it never falls through to the chat.
	return true, nil
}

// renderSessionTabs draws the chat tab strip on one line. It renders
// nothing below 44 columns or with no tabs, mirroring the other narrow
// degradations.
func (m *UI) renderSessionTabs(width int) string {
	return m.renderSessionTabsWithAction(width, "+")
}

// renderLandingSessionTabs draws the home tab strip with the new-session
// affordance pinned to the right edge.
func (m *UI) renderLandingSessionTabs(width int) string {
	return m.renderSessionTabsWithAction(width, "+ New session")
}

// renderSessionTabsWithAction draws the tab strip on one line and, when
// action is non-empty, reserves the right edge for it.
func (m *UI) renderSessionTabsWithAction(width int, action string) string {
	ids := m.sessionTabs
	active := m.activeTabIndex()
	if len(ids) == 0 && m.hasSession() {
		ids = []string{m.session.ID}
		active = 0
	}
	if width < 44 || len(ids) == 0 {
		return ""
	}
	t := m.com.Styles
	if t == nil {
		return ""
	}
	actionText := ""
	if action != "" {
		actionText = t.Tool.AgentName.Bold(true).Render(action)
	}
	stripWidth := width
	if actionText != "" {
		stripWidth -= ansi.StringWidth(actionText) + 1
	}
	if stripWidth < 20 {
		return ""
	}

	chosen, overflow := tabSelections(ids, active, stripWidth)
	titles := m.sessionTabTitles()

	type segment struct {
		text   string
		active bool
	}
	segments := make([]segment, 0, len(chosen)+1)
	for _, idx := range chosen {
		label := titles[ids[idx]]
		if label == "" {
			label = ids[idx]
		}
		segments = append(segments, segment{text: label, active: idx == active})
	}
	if overflow > 0 {
		segments = append(segments, segment{text: fmt.Sprintf("+%d", overflow)})
	}

	available := stripWidth - (len(segments) + 1)
	if available < len(segments) {
		return ""
	}
	base := available / len(segments)
	extra := available % len(segments)

	var b strings.Builder
	b.WriteString("│")
	for i, seg := range segments {
		segWidth := base
		if i < extra {
			segWidth++
		}
		inner := segWidth - 2
		if inner < 1 {
			return ""
		}
		text := ansi.Truncate(seg.text, inner, "…")
		text += strings.Repeat(" ", inner-ansi.StringWidth(text))
		style := t.Resource.RowDescBase.Foreground(t.Resource.DefaultDescFg)
		if seg.active {
			style = t.Tool.AgentName.Bold(true)
		}
		b.WriteString(style.Render(" " + text + " "))
		b.WriteString("│")
	}
	if actionText != "" {
		b.WriteString(" ")
		b.WriteString(actionText)
	}
	return b.String()
}

// handleTabKey dispatches the tab-strip keys while in the chat. It runs
// ahead of the focus handlers, so cycling works from the composer too.
func (m *UI) handleTabKey(msg tea.KeyPressMsg) (bool, tea.Cmd) {
	if m.state != uiChat || !m.hasSession() || m.activeInline != nil {
		return false, nil
	}
	// A busy editor keeps its keys: ctrl+w is word delete there, and
	// completions or bang mode own the prompt. Cycling and direct tab
	// selection still work over a draft; close and reopen wait.
	editorBusy := m.focus == uiFocusEditor &&
		(m.completionsOpen || m.bangMode || m.textarea.Value() != "")
	switch {
	case key.Matches(msg, m.keyMap.Chat.TabNext):
		return true, m.cycleSessionTab(1)
	case key.Matches(msg, m.keyMap.Chat.TabPrev):
		return true, m.cycleSessionTab(-1)
	case !editorBusy && key.Matches(msg, m.keyMap.Chat.TabClose):
		if len(m.sessionTabs) == 0 {
			return false, nil
		}
		return true, m.closeSessionTab(m.sessionTabs[m.clampActiveTab()])
	case !editorBusy && key.Matches(msg, m.keyMap.Chat.TabReopen):
		return true, m.reopenClosedTab()
	case msg.Mod&tea.ModCtrl != 0 && msg.Code >= '1' && msg.Code <= '9':
		idx := int(msg.Code - '1')
		if idx < len(m.sessionTabs) {
			return true, m.activateSessionTab(idx)
		}
		return true, nil
	}
	return false, nil
}
