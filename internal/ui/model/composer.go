package model

import (
	"cmp"
	"fmt"
	"strings"
	"unicode"

	"charm.land/lipgloss/v2"
	"github.com/charmbracelet/crush/internal/home"
	"github.com/charmbracelet/crush/internal/ui/common"
	"github.com/charmbracelet/crush/internal/ui/completions"
	"github.com/charmbracelet/crush/internal/workspace"
	"github.com/charmbracelet/x/ansi"
)

// composerFrameWidth is the number of columns the composer frame consumes on
// the left. The bottom edge adds a row that replaces the old bottom margin.
const composerFrameWidth = 1

// composerChromeHeight is the number of extra rows the composer adds around
// the textarea: a top padding row, the metadata row, and the footer below
// the frame. The frame itself is a hairline left rule with no bottom edge.
const composerChromeHeight = 3

// composerBodyPadding is the left and right inset of the composer body. The
// prompt tightens on narrow terminals so the text keeps enough room.
func (m *UI) composerBodyPadding() int {
	if m.width < 44 {
		return 1
	}
	return 2
}

// composerAttachmentRows reports the rows the attachment chip strip occupies.
func (m *UI) composerAttachmentRows() int {
	if !m.composerChromeRows() || m.attachments == nil || len(m.attachments.List()) == 0 {
		return 0
	}
	return 1
}

// composerPreviewGap is the blank row separating thumbnails from chips.
func (m *UI) composerPreviewGap() int {
	if m.composerPreviewRows() > 0 && m.composerAttachmentRows() > 0 {
		return 1
	}
	return 0
}

// composerRowsAboveTextarea is the number of body rows between the top
// padding row and the textarea.
func (m *UI) composerRowsAboveTextarea() int {
	return m.composerPreviewRows() + m.composerPreviewGap() + m.composerAttachmentRows()
}

// frameComposer wraps the editor body in the composer frame. The body must
// already be sized to width-composerFrameWidth so the frame fits inside the
// editor area.
func (m *UI) frameComposer(width int, body string) string {
	style := m.com.Styles.Editor.Frame
	switch {
	case m.bangMode && m.focus == uiFocusEditor:
		style = m.com.Styles.Editor.FrameShell
	case m.bangMode:
		style = m.com.Styles.Editor.FrameShellBlurred
	case m.focus != uiFocusEditor:
		style = m.com.Styles.Editor.FrameBlurred
	}
	return style.Width(width).Render(body)
}

// composerChromeRows reports whether the chat composer reserves its metadata
// and footer rows. The home prompt and inline editors own their own chrome.
func (m *UI) composerChromeRows() bool {
	return m.state == uiChat && m.activeInline == nil
}

// composerMeta is the data the metadata row can show, mirroring OpenCode's
// agent, auto, model, provider, variant, speed, and limit display.
type composerMeta struct {
	agent    string
	auto     bool
	model    string
	provider string
	variant  string
	speed    string
	limit    string
}

// composerMetaDisplay gathers the metadata for the selected model.
func (m *UI) composerMetaDisplay() composerMeta {
	var d composerMeta
	if m.bangMode {
		d.agent = "Shell"
	}
	model := m.selectedLargeModel()
	if model == nil {
		return d
	}
	if d.agent == "" {
		d.agent = titlecase(model.Agent)
	}
	d.auto = m.permModeCached().SkipsPrompts()
	d.provider = m.providerDisplayName(model.ModelCfg.Provider)
	d.model = cmp.Or(model.CatwalkCfg.Name, model.ModelCfg.Model)
	d.variant = composerVariant(model)
	if model.CatwalkCfg.ContextWindow > 0 {
		d.limit = formatContextWindow(model.CatwalkCfg.ContextWindow)
	}
	return d
}

// composerMetaLayout fits the metadata into width, dropping fields in the
// same order as OpenCode: auto permissions, the provider, then the provider's
// short form, and finally truncating the model name.
func (m *UI) composerMetaLayout(width int, d composerMeta) composerMeta {
	narrow := m.width < 44
	agent := d.agent
	if narrow {
		agent = ""
	}
	provider := d.provider
	if narrow {
		provider = ""
	}

	full := d
	full.agent = agent
	full.provider = provider
	short := provider
	if i := strings.LastIndex(provider, " / "); i >= 0 {
		short = provider[i+3:]
	}

	candidates := []composerMeta{
		full,
		{agent: agent, model: d.model, provider: provider, variant: d.variant, speed: d.speed, limit: d.limit},
		{agent: agent, model: d.model, provider: short, variant: d.variant, speed: d.speed, limit: d.limit},
		{agent: agent, model: d.model, variant: d.variant, speed: d.speed, limit: d.limit},
	}
	for _, candidate := range candidates {
		if composerMetaWidth(candidate) <= width {
			return candidate
		}
	}

	prefix := 0
	if agent != "" {
		prefix = ansi.StringWidth(agent + " · ")
	}
	suffix := 0
	if d.variant != "" {
		suffix += ansi.StringWidth(" · " + d.variant)
	}
	if d.speed != "" {
		suffix += ansi.StringWidth(" · " + d.speed)
	}
	if d.limit != "" {
		suffix += ansi.StringWidth("  " + d.limit)
	}
	out := composerMeta{
		agent:   agent,
		model:   truncateMeta(d.model, max(9, width-prefix-suffix)),
		variant: d.variant,
		speed:   d.speed,
		limit:   d.limit,
	}
	return out
}

// composerMetaWidth is the flat width of a metadata layout.
func composerMetaWidth(d composerMeta) int {
	return ansi.StringWidth(composerMetaPlain(d))
}

// composerMetaPlain renders a metadata layout without styling, for measuring.
func composerMetaPlain(d composerMeta) string {
	var parts []string
	if d.agent != "" {
		parts = append(parts, d.agent)
	}
	if d.auto {
		parts = append(parts, "auto")
	}
	if d.model != "" {
		if d.agent != "" {
			parts = append(parts, "·")
		}
		parts = append(parts, d.model)
	}
	if d.provider != "" {
		parts = append(parts, d.provider)
	}
	if d.variant != "" {
		parts = append(parts, "·", d.variant)
	}
	if d.speed != "" {
		parts = append(parts, "·", d.speed)
	}
	text := strings.Join(parts, " ")
	if d.limit != "" {
		text += "  " + d.limit
	}
	return text
}

// composerMetadataRow renders the mode and model line inside the composer
// body, matching the landing prompt: `Build · <model>` (mode first). Context
// and cost live on the status line and the rail; reasoning effort stays
// reachable from the effort key rather than the row.
func (m *UI) composerMetadataRow(width int) string {
	if width <= 0 {
		return ""
	}
	t := m.com.Styles
	d := m.composerMetaDisplay()
	if m.bangMode {
		style := t.Editor.MetadataAgentShell
		if m.focus != uiFocusEditor {
			style = style.UnsetBold()
		}
		return ansi.Truncate(style.Render(d.agent), width, "")
	}
	if d.model == "" {
		return ""
	}

	mode := t.Editor.MetadataAgent.Render(firstScreenAgentLabel(m.mode))
	dot := t.Editor.MetadataDot.Render(" · ")
	prefix := ansi.StringWidth(mode + dot)
	model := truncateMeta(d.model, max(1, width-prefix))
	return ansi.Truncate(mode+dot+t.Editor.MetadataModel.Render(model), width, "")
}

// composerFooterRow renders the run state while the agent or a subagent
// works, or the working directory and branch while everything is idle. It
// sits below the frame.
func (m *UI) composerFooterRow(width int) string {
	if width <= 0 {
		return ""
	}
	t := m.com.Styles

	// A subagent keeps the session busy even after the main agent returns,
	// so the footer must keep saying so rather than fall back to cwd:branch
	// (DESIGN.md §7.2).
	subagents := m.subAgentsRunning
	mainBusy := m.isAgentBusy()
	if mainBusy || subagents > 0 {
		spinner := m.footerSpinner()
		var parts []string
		if mainBusy {
			key := t.Editor.MetadataModel.Render("esc ")
			label := t.Editor.Footer.Render("interrupt")
			if m.isCanceling {
				spinner = t.Editor.FooterWarn.Render(m.footerScannerFrame())
				key = t.Editor.FooterWarn.Render("esc ")
				label = t.Editor.FooterWarn.Render("again to interrupt")
			}
			parts = append(parts, key+label)
		}
		if subagents > 0 {
			parts = append(parts, t.Editor.Footer.Render(subagentWorkingLabel(subagents)))
		}
		line := spinner + " " + strings.Join(parts, "  ")
		if mainBusy && !m.isCanceling {
			if _, ok := m.chat.BackgroundableShell(); ok {
				line += "  " + t.Editor.Footer.Render("Press ") +
					t.Editor.MetadataModel.Render(m.backgroundKeyLabel()) +
					t.Editor.Footer.Render(" to run this in the background")
			}
		}
		return t.Editor.Footer.Render(m.alignFooterPath(line, width))
	}

	return t.Editor.Footer.Render(m.alignFooterPath("", width))
}

// footerSpinner renders the Knight-Rider scanner OpenCode shows next to
// the interrupt hint while work runs. Reduced motion (or animations off)
// keeps the static [⋯] fallback so the state still reads without moving.
func (m *UI) footerSpinner() string {
	t := m.com.Styles
	style := t.Editor.MetadataAgent
	if m.bangMode {
		style = t.Editor.MetadataAgentShell
	}
	if m.reduceMotion {
		return style.Render("[⋯]")
	}
	return style.Render(m.footerScannerFrame())
}

// footerScannerFrame returns the current Knight-Rider frame: an 8-cell
// bidirectional scanner with a 6-cell trail, holds at both ends (30 start,
// 9 end), inactive cells dimmed to dots. Frames advance with homeFrame,
// which ticks only while something is animating, so the scanner is still
// whenever the clock is idle.
func (m *UI) footerScannerFrame() string {
	const width, trail, holdStart, holdEnd = 8, 6, 30, 9
	total := width + holdEnd + (width - 1) + holdStart
	frame := m.homeFrame % total
	var pos int
	var forward bool
	switch {
	case frame < width:
		pos, forward = frame, true
	case frame < width+holdEnd:
		pos, forward = width-1, true
	case frame < width+holdEnd+width-1:
		pos, forward = width-2-(frame-width-holdEnd), false
	default:
		pos, forward = 0, false
	}
	var b strings.Builder
	for i := range width {
		var dist int
		if forward {
			dist = pos - i
		} else {
			dist = i - pos
		}
		if dist >= 0 && dist < trail {
			b.WriteString("■")
		} else {
			b.WriteString("⬝")
		}
	}
	return b.String()
}

// alignFooterPath pins the cwd:branch label to the right edge of the footer
// row, keeping any left-hand content (the run state) where it is. When both
// cannot fit, the left content wins and the path is dropped.
func (m *UI) alignFooterPath(left string, width int) string {
	var label string
	if m.com.Workspace != nil {
		label = home.Short(m.com.Workspace.WorkingDir())
		if branch := m.gitBranchLabel(); branch != "" {
			label += ":" + branch
		}
		if source := m.composerSourceLabel(); source != "" {
			label += "  " + source
		}
	}
	if left == "" {
		if ansi.StringWidth(label) <= width {
			return strings.Repeat(" ", max(0, width-ansi.StringWidth(label))) + label
		}
		if ansi.StringWidth(label) > 1 {
			return ansi.TruncateLeft(label, ansi.StringWidth(label)-(width-1), "…")
		}
		return label
	}
	gap := width - ansi.StringWidth(left) - ansi.StringWidth(label)
	if gap < 2 {
		return ansi.Truncate(left, width, "…")
	}
	return left + strings.Repeat(" ", gap) + label
}

// subagentWorkingLabel names the subagents the footer is waiting on, using
// the singular for one.
func subagentWorkingLabel(n int) string {
	if n == 1 {
		return "1 subagent working"
	}
	return fmt.Sprintf("%d subagents working", n)
}

// composerSourceLabel summarizes the attachments feeding the prompt, or ""
// when there is no source. It never invents editor context: Crush has no IDE
// integration (DESIGN.md §7.2).
func (m *UI) composerSourceLabel() string {
	if m.attachments == nil {
		return ""
	}
	list := m.attachments.List()
	switch len(list) {
	case 0:
		return ""
	case 1:
		if name := list[0].FileName; name != "" {
			return name
		}
		return "1 attachment"
	default:
		return fmt.Sprintf("%d attachments", len(list))
	}
}

// backgroundKeyLabel returns the configured key that moves a running shell
// to the background.
func (m *UI) backgroundKeyLabel() string {
	if help := m.keyMap.Chat.Background.Help(); help.Key != "" {
		return help.Key
	}
	return strings.Join(m.keyMap.Chat.Background.Keys(), "/")
}

// providerDisplayName returns the configured provider name, falling back to
// its ID when the provider is not in the config.
func (m *UI) providerDisplayName(id string) string {
	if id == "" {
		return ""
	}
	if cfg := m.com.Config(); cfg != nil {
		if provider, ok := cfg.Providers.Get(id); ok {
			return cmp.Or(provider.Name, id)
		}
	}
	return id
}

// composerVariant renders the active reasoning level for the metadata row.
func composerVariant(model *workspace.AgentModel) string {
	if model == nil || !model.CatwalkCfg.CanReason() {
		return ""
	}
	if len(model.CatwalkCfg.Reasoning.EffortLevels) == 0 {
		if model.ModelCfg.Think {
			return "Thinking"
		}
		return ""
	}
	effort := cmp.Or(model.ModelCfg.ReasoningEffort, model.CatwalkCfg.Reasoning.DefaultEffortLevel)
	return common.FormatReasoningEffort(effort)
}

// titlecase upper-cases the first rune of an agent ID.
func titlecase(s string) string {
	if s == "" {
		return ""
	}
	r := []rune(s)
	r[0] = unicode.ToUpper(r[0])
	return string(r)
}

// truncateMeta shortens a metadata field to width, dropping the trailing
// space before the ellipsis.
func truncateMeta(text string, width int) string {
	if ansi.StringWidth(text) <= width {
		return text
	}
	out := ""
	for _, r := range text {
		if ansi.StringWidth(out+string(r))+1 > width {
			break
		}
		out += string(r)
	}
	return strings.TrimRight(out, " ") + "…"
}

// formatContextWindow renders a token limit with K/M units.
func formatContextWindow(tokens int64) string {
	switch {
	case tokens >= 1_000_000:
		return fmt.Sprintf("%.1fM context", float64(tokens)/1_000_000)
	case tokens >= 1_000:
		return fmt.Sprintf("%dK context", tokens/1_000)
	default:
		return fmt.Sprintf("%d context", tokens)
	}
}

// composerBodyStyle is the styled surface the prompt body sits on. Its width
// includes the horizontal padding.
func (m *UI) composerBodyStyle(width int) lipgloss.Style {
	pad := m.composerBodyPadding()
	bodyWidth := max(0, width-composerFrameWidth)
	return m.com.Styles.Editor.ComposerBody.
		Width(bodyWidth).
		Padding(0, pad).
		PaddingTop(1)
}

// composerAutocompleteVisible reports whether the completion popup fits. Like
// OpenCode, a prompt shorter than 14 rows keeps the popup out of the way.
func (m *UI) composerAutocompleteVisible() bool {
	if m.isHome() || !m.completionsOpen || !m.completions.HasItems() {
		return false
	}
	return m.layout.editor.Dy() >= 14
}

// shouldRouteCompletions reports whether keystrokes should go to the
// completions popup. File/mention popups mirror visibility so an undrawn
// popup never consumes Enter/Tab/arrows invisibly (#37). Command-mode
// (slash) popups always route: the slash palette is the primary UI for
// commands and must remain usable on short terminals.
func (m *UI) shouldRouteCompletions() bool {
	if m.composerAutocompleteVisible() {
		return true
	}
	return m.completionsOpen && m.completions.HasItems() && m.completions.Mode() == completions.ModeCommand && !m.isHome()
}
