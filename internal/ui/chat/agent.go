package chat

import (
	"encoding/json"
	"fmt"
	"strings"
	"time"

	"charm.land/lipgloss/v2"
	"charm.land/lipgloss/v2/tree"
	"github.com/charmbracelet/crush/internal/agent"
	"github.com/charmbracelet/crush/internal/message"
	"github.com/charmbracelet/crush/internal/session"
	"github.com/charmbracelet/crush/internal/ui/styles"
	"github.com/charmbracelet/x/ansi"
)

// -----------------------------------------------------------------------------
// Agent Tool
// -----------------------------------------------------------------------------

// NestedToolContainer is an interface for tool items that can contain nested tool calls.
type NestedToolContainer interface {
	NestedTools() []ToolMessageItem
	SetNestedTools(tools []ToolMessageItem)
	AddNestedTool(tool ToolMessageItem)
}

type SessionNavigable interface {
	ChildSessionID() (string, bool)
}

// AgentToolMessageItem is a message item that represents an agent tool call.
// It renders as a single subagent row and no longer renders its subagent's
// nested tools: a row navigates to the child session instead.
type AgentToolMessageItem struct {
	*baseToolMessageItem

	// dispatchLabel is set for subagent calls that were handed off, which return as soon
	// as the subagent starts. Such an item keeps spinning until the
	// subagent's report arrives and clears it, since the tool result
	// landing says only that the subagent launched, not that it is done.
	dispatchLabel    string
	dispatchReported bool
	dispatchStarted  time.Time
	// dispatchReportedAt is when the report landed. The sidebar retires a
	// subagent that has been finished a while, so the section does not
	// grow for the whole session.
	dispatchReportedAt time.Time
	report             *message.SubAgentReport
	childSessionID     string
	// waitingTool names a nested tool blocked on permission, or "".
	waitingTool string
}

var (
	_ ToolMessageItem  = (*AgentToolMessageItem)(nil)
	_ SessionNavigable = (*AgentToolMessageItem)(nil)
)

// NewAgentToolMessageItem creates a new [AgentToolMessageItem].
func NewAgentToolMessageItem(
	sty *styles.Styles,
	toolCall message.ToolCall,
	result *message.ToolResult,
	canceled bool,
) *AgentToolMessageItem {
	t := &AgentToolMessageItem{}
	t.baseToolMessageItem = newBaseToolMessageItem(sty, toolCall, result, &AgentToolRenderContext{agent: t}, canceled)
	t.parseDispatchLabel(toolCall)
	t.adoptDispatchName(result)
	// For the agent tool we keep spinning until the tool call is finished.
	// A dispatched subagent runs on past its tool result, so it spins
	// until its report arrives instead.
	t.spinningFunc = func(state SpinningState) bool {
		if t.dispatchLabel != "" {
			return !t.dispatchSettled() && !state.IsCanceled()
		}
		return !state.HasResult() && !state.IsCanceled()
	}
	return t
}

// parseDispatchLabel reads the subagent's label out of a subagent
// call. The tool call arrives with its input still streaming, so the label is
// re-read on every update until it parses rather than once at construction.
func (a *AgentToolMessageItem) parseDispatchLabel(toolCall message.ToolCall) {
	if toolCall.Name != agent.SubagentToolName || a.dispatchLabel != "" {
		return
	}
	var params agent.AgentDispatchParams
	if json.Unmarshal([]byte(toolCall.Input), &params) == nil && strings.TrimSpace(params.Label) != "" {
		a.dispatchLabel = strings.TrimSpace(params.Label)
		a.dispatchStarted = time.Now()
	}
}

// adoptDispatchName takes the subagent name the result gave, which is the
// name the report arrives under. A blocking agent call that moved to the
// background becomes a dispatched subagent here.
func (a *AgentToolMessageItem) adoptDispatchName(result *message.ToolResult) {
	if result == nil || result.Metadata == "" {
		return
	}
	var meta struct {
		Label        string `json:"label"`
		Backgrounded bool   `json:"backgrounded"`
		SessionID    string `json:"session_id"`
	}
	if json.Unmarshal([]byte(result.Metadata), &meta) != nil || meta.Label == "" {
		return
	}
	if meta.SessionID != "" {
		a.childSessionID = meta.SessionID
	}
	if a.dispatchLabel == "" && meta.Backgrounded {
		a.dispatchStarted = time.Now()
	}
	if a.dispatchLabel != "" || meta.Backgrounded {
		a.dispatchLabel = meta.Label
	}
}

// SetResult records the result and, for a dispatch, the name it returned.
func (a *AgentToolMessageItem) SetResult(res *message.ToolResult) {
	a.baseToolMessageItem.SetResult(res)
	a.adoptDispatchName(res)
}

// SetToolCall updates the tool call, picking up the dispatch label once the
// streamed input is complete enough to parse.
func (a *AgentToolMessageItem) SetToolCall(tc message.ToolCall) {
	a.baseToolMessageItem.SetToolCall(tc)
	a.parseDispatchLabel(tc)
}

// DispatchLabel returns the label of the subagent this item dispatched, or
// the empty string for a synchronous agent call.
func (a *AgentToolMessageItem) DispatchLabel() string { return a.dispatchLabel }

// MarkNestedToolAwaitingPermission records that a nested tool in this
// subagent is blocked on a permission prompt (#36).
func (a *AgentToolMessageItem) MarkNestedToolAwaitingPermission(toolName string) {
	a.waitingTool = toolName
	a.clearCache()
	a.Bump()
}

// MarkNestedToolRunning clears the permission-wait state for toolName.
func (a *AgentToolMessageItem) MarkNestedToolRunning(toolName string) {
	if a.waitingTool == toolName {
		a.waitingTool = ""
		a.clearCache()
		a.Bump()
	}
}

// WaitingTool returns the nested tool awaiting permission, if any.
func (a *AgentToolMessageItem) WaitingTool() string { return a.waitingTool }

// MarkDispatchRunning puts the item back into its working state after its
// subagent was reopened with a follow-up.
func (a *AgentToolMessageItem) MarkDispatchRunning() {
	if !a.dispatchReported {
		return
	}
	a.dispatchReported = false
	a.dispatchStarted = time.Now()
	a.dispatchReportedAt = time.Time{}
	// The previous run's report is stale once the subagent is reopened:
	// keeping it would render the old outcome and description over the
	// new run. The next report replaces it.
	a.report = nil
	a.clearCache()
	a.Bump()
}

// MarkDispatchReported records that the dispatched subagent reported back,
// which stops the item's spinner.
func (a *AgentToolMessageItem) MarkDispatchReported() {
	if a.dispatchReported {
		return
	}
	a.dispatchReported = true
	a.dispatchReportedAt = time.Now()
	a.clearCache()
	a.Bump()
}

func (a *AgentToolMessageItem) SetReport(report message.SubAgentReport) {
	a.report = &report
	if report.SessionID != "" {
		a.childSessionID = report.SessionID
	}
	a.MarkDispatchReported()
	a.clearCache()
	a.Bump()
}

func (a *AgentToolMessageItem) Report() *message.SubAgentReport {
	return a.report
}

func (a *AgentToolMessageItem) HasReport() bool {
	return a.report != nil
}

func (a *AgentToolMessageItem) ChildSessionID() (string, bool) {
	if a.childSessionID != "" {
		return a.childSessionID, true
	}
	if a.messageID == "" || a.toolCall.ID == "" {
		return "", false
	}
	return session.AgentToolSessionID(a.messageID, a.toolCall.ID), true
}

func (a *AgentToolMessageItem) SetChildSessionID(id string) {
	a.childSessionID = id
}

// dispatchSettled reports whether a dispatched subagent is done: it reported
// back, or the dispatch was refused and nothing ever started.
func (a *AgentToolMessageItem) dispatchSettled() bool {
	return a.dispatchReported || (a.result != nil && a.result.IsError)
}

// Advance implements [Animatable].
//
// Advances the row's own spinner and bumps the item's list-cache
// version. Without the bump, the list cache would serve the previously
// rendered frame indefinitely and the spinner would appear frozen.
func (a *AgentToolMessageItem) Advance() bool {
	if a.Status() == ToolStatusCanceled {
		return false
	}
	// A dispatched subagent keeps working after its tool result lands, so
	// its animation runs until the report arrives.
	if a.dispatchLabel == "" && a.result != nil {
		return false
	}
	if a.dispatchLabel != "" && a.dispatchSettled() {
		return false
	}
	changed := a.anim.Advance()
	if changed {
		a.Bump()
	}
	return changed
}

// advanceNested advances every spinning animatable tool in tools and
// reports whether any of them changed.
func advanceNested(tools []ToolMessageItem) bool {
	changed := false
	for _, nestedTool := range tools {
		if s, ok := nestedTool.(Animatable); ok && s.Spinning() && s.Advance() {
			changed = true
		}
	}
	return changed
}

// DispatchStatus reports what a dispatched subagent is up to. The second
// return is false for a synchronous agent call or a refused dispatch.
func (a *AgentToolMessageItem) DispatchStatus() (DispatchStatus, bool) {
	if a.dispatchLabel == "" || (a.result != nil && a.result.IsError) {
		return DispatchStatus{}, false
	}
	status := DispatchStatus{
		Label:    a.dispatchLabel,
		Running:  !a.dispatchSettled() && a.Status() != ToolStatusCanceled,
		Started:  a.dispatchStarted,
		Finished: a.dispatchReportedAt,
	}
	if status.Running && a.waitingTool != "" {
		status.WaitingPermission = true
		status.WaitingTool = a.waitingTool
	}
	status.SessionID = a.childSessionID
	return status, true
}

// DispatchStatus describes what a dispatched subagent is up to.
type DispatchStatus struct {
	Label    string
	Running  bool
	Started  time.Time
	Finished time.Time // When its report landed; zero while running.
	// WaitingPermission is true while a nested tool in this subagent is
	// blocked on a permission prompt; WaitingTool names that tool (#36).
	WaitingPermission bool
	WaitingTool       string
	// SessionID is the child session this dispatch runs in, when known.
	SessionID string
}

// AgentToolRenderContext renders agent tool messages.
type AgentToolRenderContext struct {
	agent *AgentToolMessageItem
}

// RenderTool implements the [ToolRenderer] interface.
func (r *AgentToolRenderContext) RenderTool(sty *styles.Styles, width int, opts *ToolRenderOpts) string {
	cappedWidth := cappedMessageWidth(width)
	if !opts.ToolCall.Finished && !opts.IsCanceled() && r.agent.report == nil {
		return pendingInlineTool(sty, "Delegating…", opts.Anim)
	}

	status := opts.Status
	if report := r.agent.report; report != nil {
		status = reportToolStatus(report)
	}
	// A dispatched subagent keeps running after its tool result lands,
	// when the computed tool status already reads success. Until its
	// report settles the dispatch, the row is a running row.
	if r.agent.dispatchLabel != "" && !r.agent.dispatchSettled() {
		status = ToolStatusRunning
	}

	label := r.agent.dispatchLabel
	if label == "" {
		// Synchronous calls carry no stable label, so the row names the tool.
		label = prettifyToolName(opts.ToolCall.Name)
	}

	description := subagentDispatchDescription(opts, r.agent.report)
	return SubagentRow(sty, status, label, description, dispatchRunModel(opts), cappedWidth, opts)
}

// subagentDispatchDescription derives the row's description in priority
// order: the report's first output line, the backgrounded task, then the
// dispatch prompt's first line.
func subagentDispatchDescription(opts *ToolRenderOpts, report *message.SubAgentReport) string {
	if report != nil && report.Output != "" {
		first, _, _ := strings.Cut(report.Output, "\n")
		return strings.TrimSpace(first)
	}
	if task := backgroundedTask(opts); task != "" {
		return task
	}
	var params agent.AgentDispatchParams
	if err := json.Unmarshal([]byte(opts.ToolCall.Input), &params); err == nil {
		first, _, _ := strings.Cut(params.Prompt, "\n")
		return strings.TrimSpace(first)
	}
	return ""
}

// -----------------------------------------------------------------------------
// Agentic Fetch Tool
// -----------------------------------------------------------------------------

// AgenticFetchToolMessageItem is a message item that represents an agentic fetch tool call.
type AgenticFetchToolMessageItem struct {
	*baseToolMessageItem

	nestedTools []ToolMessageItem
}

var (
	_ ToolMessageItem     = (*AgenticFetchToolMessageItem)(nil)
	_ NestedToolContainer = (*AgenticFetchToolMessageItem)(nil)
)

// NewAgenticFetchToolMessageItem creates a new [AgenticFetchToolMessageItem].
func NewAgenticFetchToolMessageItem(
	sty *styles.Styles,
	toolCall message.ToolCall,
	result *message.ToolResult,
	canceled bool,
) *AgenticFetchToolMessageItem {
	t := &AgenticFetchToolMessageItem{}
	t.baseToolMessageItem = newBaseToolMessageItem(sty, toolCall, result, &AgenticFetchToolRenderContext{fetch: t}, canceled)
	// For the agentic fetch tool we keep spinning until the tool call is finished.
	t.spinningFunc = func(state SpinningState) bool {
		return !state.HasResult() && !state.IsCanceled()
	}
	return t
}

// Advance implements [Animatable]. See [AgentToolMessageItem.Advance]
// for the parent-bump rationale; without an override the embedded base
// Advance would never advance the nested children.
func (a *AgenticFetchToolMessageItem) Advance() bool {
	if a.result != nil || a.Status() == ToolStatusCanceled {
		return false
	}
	changed := a.anim.Advance()
	changed = advanceNested(a.nestedTools) || changed
	if changed {
		a.Bump()
	}
	return changed
}

// restyleAnim implements [animRestyler]. See
// [AgentToolMessageItem.restyleAnim] for the nested-tool rationale.
func (a *AgenticFetchToolMessageItem) restyleAnim() {
	a.baseToolMessageItem.restyleAnim()
	for _, nested := range a.nestedTools {
		if ar, ok := nested.(animRestyler); ok {
			ar.restyleAnim()
		}
	}
}

// NestedTools returns the nested tools.
func (a *AgenticFetchToolMessageItem) NestedTools() []ToolMessageItem {
	return a.nestedTools
}

// SetNestedTools sets the nested tools. Always bumps the version;
// see [AgentToolMessageItem.SetNestedTools] for the rationale.
func (a *AgenticFetchToolMessageItem) SetNestedTools(tools []ToolMessageItem) {
	a.nestedTools = tools
	a.clearCache()
	a.Bump()
}

// AddNestedTool adds a nested tool.
func (a *AgenticFetchToolMessageItem) AddNestedTool(tool ToolMessageItem) {
	// Mark nested tools as simple (compact) rendering.
	if s, ok := tool.(Compactable); ok {
		s.SetCompact(true)
	}
	a.nestedTools = append(a.nestedTools, tool)
	a.clearCache()
	a.Bump()
}

// AgenticFetchToolRenderContext renders agentic fetch tool messages.
type AgenticFetchToolRenderContext struct {
	fetch *AgenticFetchToolMessageItem
}

// agenticFetchParams matches tools.AgenticFetchParams.
type agenticFetchParams struct {
	URL    string `json:"url,omitempty"`
	Prompt string `json:"prompt"`
}

// RenderTool implements the [ToolRenderer] interface.
func (r *AgenticFetchToolRenderContext) RenderTool(sty *styles.Styles, width int, opts *ToolRenderOpts) string {
	cappedWidth := cappedMessageWidth(width)
	if !opts.ToolCall.Finished && !opts.IsCanceled() && len(r.fetch.nestedTools) == 0 {
		return pendingInlineTool(sty, "Fetching from the web…", opts.Anim)
	}

	var params agenticFetchParams
	_ = json.Unmarshal([]byte(opts.ToolCall.Input), &params)

	prompt := params.Prompt
	if !opts.ExpandedContent {
		prompt = strings.ReplaceAll(prompt, "\n", " ")
	}

	// Build header with optional URL param.
	var toolParams []string
	if params.URL != "" {
		toolParams = append(toolParams, params.URL)
	}

	if name := backgroundedName(opts); name != "" {
		toolParams = []string{subagentTarget(sty, name)}
	}
	header := toolHeader(sty, opts.Status, "Agentic Fetch", cappedWidth, opts, toolParams...)
	if opts.Compact {
		return header
	}

	// Build the prompt tag.
	promptTag := sty.Tool.AgenticFetchPromptTag.Render("Prompt")
	promptTagWidth := lipgloss.Width(promptTag)

	// Calculate remaining width for prompt text.
	remainingWidth := min(cappedWidth-promptTagWidth-3, maxTextWidth-promptTagWidth-3) // -3 for spacing

	promptText := sty.Tool.AgentPrompt.Width(remainingWidth).Render(prompt)

	header = lipgloss.JoinVertical(
		lipgloss.Left,
		header,
		"",
		lipgloss.JoinHorizontal(
			lipgloss.Left,
			promptTag,
			" ",
			promptText,
		),
	)

	// Build tree with nested tool calls.
	childTools := tree.Root(header)

	addNestedTools(sty, childTools, r.fetch.nestedTools, remainingWidth, opts.ExpandedContent)

	// Build parts.
	var parts []string
	parts = append(parts, roundedTree(childTools, promptTagWidth-5).String())

	// Show animation if still running.
	if !opts.HasResult() && !opts.IsCanceled() {
		parts = append(parts, "", opts.Anim.Render())
	}

	result := lipgloss.JoinVertical(lipgloss.Left, parts...)

	// Add body content when completed.
	if opts.HasResult() && opts.Result.Content != "" {
		body := toolOutputMarkdownContent(sty, opts.Result.Content, cappedWidth-toolBodyLeftPaddingTotal, opts.ExpandedContent)
		return joinToolParts(result, body)
	}

	return result
}

// collapsedNestedTools is how many of a subagent's latest tool calls show
// while its item is collapsed. Drawing every call made a busy subagent's
// item slower on each frame and taller than the screen.
const collapsedNestedTools = 10

// addNestedTools adds a subagent's tool calls to its tree, only the latest
// ones unless the item is expanded.
func addNestedTools(sty *styles.Styles, root *tree.Tree, nested []ToolMessageItem, width int, expanded bool) {
	if hidden := len(nested) - collapsedNestedTools; hidden > 0 && !expanded {
		root.Child(sty.Tool.ParamMain.Render(fmt.Sprintf("… %d earlier tool calls", hidden)))
		nested = nested[hidden:]
	}
	for _, tool := range nested {
		root.Child(tool.Render(width))
	}
}

// SubagentRow renders one subagent dispatch as a single line: the status
// glyph, the subagent's name in its identity hue, its label, the latest
// action or final summary, and its model. A running dispatch keeps that
// identity row with the pending glyph; only the streaming-input state
// renders as "Delegating…", and RenderTool owns that label. Subagent
// detail belongs in the child session the row navigates to, so the row
// never grows a body, even when the item is expanded.
func SubagentRow(sty *styles.Styles, status ToolStatus, label, description, model string, width int, opts *ToolRenderOpts) string {
	rowOpts := opts
	if opts != nil {
		copied := *opts
		copied.ExpandedContent = false
		rowOpts = &copied
	}
	header := toolHeader(sty, status, RenderSubagentName(sty, label), width, rowOpts, subagentRowDescription(sty, description))
	return appendSubagentRowModel(sty, header, model, width)
}

// subagentRowDescription renders "— <description>", the em dash opencode
// puts between the agent and its description, or nothing when there is
// no description to show. Runs of whitespace collapse to single spaces,
// so a multiline description cannot make the row wrap.
func subagentRowDescription(sty *styles.Styles, description string) string {
	desc := strings.Join(strings.Fields(description), " ")
	if desc == "" {
		return ""
	}
	return sty.Tool.ParamMain.Render("— " + desc)
}

// appendSubagentRowModel appends " · <model>" to a rendered header,
// truncating the model rather than pushing the row past the width.
func appendSubagentRowModel(sty *styles.Styles, header, model string, width int) string {
	model = strings.TrimSpace(model)
	if model == "" {
		return header
	}
	const minModelWidth = 12
	// Reserve the leading space and the two-cell "· " separator as well
	// as the model text, or the appended suffix overflows the row.
	const separatorWidth = 3
	room := width - lipgloss.Width(header) - separatorWidth
	if room < minModelWidth {
		return header
	}
	return header + " " + sty.Tool.ParamMain.Render("· "+ansi.Truncate(model, room, "…"))
}

// subagentHeader renders "✓ Create Subagent → Betty date-impl (model=hyper/glm-5)", truncating the model rather than dropping it.
func subagentHeader(sty *styles.Styles, status ToolStatus, name, label, model string, width int, opts *ToolRenderOpts) string {
	header := toolHeader(sty, status, name, width, opts, subagentTarget(sty, label))
	const minModelWidth = 12
	room := width - lipgloss.Width(header) - 1
	if model == "" || room < minModelWidth {
		return header
	}
	return header + " " + sty.Tool.ParamMain.Render(ansi.Truncate("(model="+model+")", room, "…)"))
}

// SubagentReportTitle renders "Subagent Report → Name label" as a report's
// header does, for places that show a report without its status icon.
func SubagentReportTitle(sty *styles.Styles, label string) string {
	return sty.Tool.NameNormal.Render("Subagent Report") + " " + subagentTarget(sty, label)
}

// subagentTarget renders "→ Name label", how every subagent header names one.
func subagentTarget(sty *styles.Styles, label string) string {
	return sty.Tool.MCPArrow.String() + " " + RenderSubagentName(sty, label)
}

// RenderSubagentName renders the accented first name apart from the label.
// The first name carries the identity hue derived from the stable label
// (DESIGN.md §3.2.4); the label stays subdued.
func RenderSubagentName(sty *styles.Styles, label string) string {
	first, rest := agent.SubagentDisplayName(label)
	if first == "" {
		return sty.Tool.AgentLabel.Foreground(sty.AgentColor(rest)).Render(rest)
	}
	nameStyle := sty.Tool.AgentName.Foreground(sty.AgentColor(rest))
	return nameStyle.Render(first) + " " + sty.Tool.AgentLabel.Render(rest)
}

// backgroundedName is the name a blocking call took when it was backgrounded.
func backgroundedName(opts *ToolRenderOpts) string {
	if !opts.HasResult() || opts.Result.Metadata == "" {
		return ""
	}
	var meta agent.AgentBackgroundMetadata
	if json.Unmarshal([]byte(opts.Result.Metadata), &meta) != nil || !meta.Backgrounded {
		return ""
	}
	return meta.Label
}

func backgroundedTask(opts *ToolRenderOpts) string {
	if !opts.HasResult() || opts.Result.Metadata == "" {
		return ""
	}
	var meta agent.AgentBackgroundMetadata
	if json.Unmarshal([]byte(opts.Result.Metadata), &meta) != nil || !meta.Backgrounded {
		return ""
	}
	return meta.Task
}

func reportToolStatus(report *message.SubAgentReport) ToolStatus {
	switch report.Status {
	case string(agent.SubagentFinished):
		return ToolStatusSuccess
	case string(agent.SubagentStopped), string(agent.SubagentInterrupted):
		return ToolStatusCanceled
	case string(agent.SubagentFailed):
		return ToolStatusError
	}
	if report.Failed {
		return ToolStatusError
	}
	return ToolStatusSuccess
}

// dispatchRunModel reads the model a dispatch recorded once its subagent started.
func dispatchRunModel(opts *ToolRenderOpts) string {
	var meta agent.AgentDispatchResponseMetadata
	if opts.HasResult() {
		_ = json.Unmarshal([]byte(opts.Result.Metadata), &meta)
	}
	return meta.RunModel
}
