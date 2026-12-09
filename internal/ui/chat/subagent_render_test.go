package chat

import (
	"os"
	"strings"
	"testing"

	"github.com/charmbracelet/crush/internal/agent"
	"github.com/charmbracelet/crush/internal/message"
	"github.com/charmbracelet/crush/internal/ui/styles"
	"github.com/charmbracelet/x/ansi"
	"github.com/stretchr/testify/require"
)

func renderPlain(t *testing.T, item MessageItem) []string {
	t.Helper()
	return strings.Split(ansi.Strip(item.RawRender(100)), "\n")
}

// A report's header names the subagent and its model, and its body starts
// in the same column as the header's text rather than indented past it.
func TestSubagentReportAlignsWithHeader(t *testing.T) {
	t.Parallel()
	sty := styles.CharmtonePantera()
	item := NewSubAgentReportItem(&sty, "bjorn-date-impl", "hyper/glm-5", "All done.", false)
	lines := renderPlain(t, item)

	require.Contains(t, lines[0], "Subagent Report → Björn date-impl (model=hyper/glm-5)")
	headerText := ansi.StringWidth(lines[0][:strings.Index(lines[0], "Subagent Report")])
	body := lines[2]
	require.Equal(t, headerText, len(body)-len(strings.TrimLeft(body, " ")), "body: %q", body)
}

// The dispatch row shows the model the subagent actually runs on, which
// the dispatch result records even without an override.
func TestDispatchHeaderShowsRunModel(t *testing.T) {
	t.Parallel()
	sty := styles.CharmtonePantera()
	item := NewToolMessageItem(&sty, "msg-1", message.ToolCall{
		ID:       "call-1",
		Name:     agent.SubagentToolName,
		Input:    `{"prompt":"look","label":"audit"}`,
		Finished: true,
	}, &message.ToolResult{
		ToolCallID: "call-1",
		Content:    `Started subagent "audit".`,
		Metadata:   `{"label":"sasha-audit","run_model":"hyper/glm-5"}`,
	}, false, os.TempDir())
	lines := renderPlain(t, item)
	require.Contains(t, lines[0], "Sasha")
	require.Contains(t, lines[0], "audit")
	require.Contains(t, lines[0], "hyper/glm-5")
	require.NotContains(t, lines[0], "\n")
}

// A long model name on a narrow pane is what hid the override's model: the
// shared header drops key=value pairs once they leave under 30 columns.
func TestSubagentHeaderKeepsLongModelOnNarrowPane(t *testing.T) {
	t.Parallel()
	sty := styles.CharmtonePantera()
	h := ansi.Strip(subagentHeader(&sty, ToolStatusSuccess, "Create Subagent", "smoke-override", "anthropic/claude-haiku-4-5-20251001", 72, nil))
	require.Contains(t, h, "(model=")
	require.LessOrEqual(t, ansi.StringWidth(h), 72)
}

// A stopped subagent was stopped on purpose, so it reads as canceled, not failed.
func TestAgentStateIconStoppedIsNotAnError(t *testing.T) {
	t.Parallel()
	sty := styles.CharmtonePantera()
	require.Equal(t, toolIcon(&sty, ToolStatusCanceled), agentStateIcon(&sty, "stopped"))
	require.Equal(t, toolIcon(&sty, ToolStatusError), agentStateIcon(&sty, "failed"))
}

// Markdown output ends with its last line of text, not a painted blank line.
func TestSubagentReportHasNoBlankTail(t *testing.T) {
	t.Parallel()
	sty := styles.CharmtonePantera()
	for _, out := range []string{"Done.\n\nAll good.", "Contents:\n\n```\na\nb\n```"} {
		lines := renderPlain(t, NewSubAgentReportItem(&sty, "x", "", out, false))
		require.NotEmpty(t, strings.TrimSpace(lines[len(lines)-1]), "%q", out)
	}
}

// A subagent's first name carries the identity hue of its stable label, so
// two roles do not look alike and an unknown label keeps a stable hue.
func TestSubagentNameUsesIdentityHue(t *testing.T) {
	t.Parallel()

	sty := styles.CharmtonePantera()
	explore := RenderSubagentName(&sty, "betty-explore")
	review := RenderSubagentName(&sty, "betty-review")
	require.NotEqual(t, explore, review)
	require.Contains(t, ansi.Strip(explore), "Betty explore")

	unknown := RenderSubagentName(&sty, "betty-zeta-impl")
	require.Equal(t, unknown, RenderSubagentName(&sty, "betty-zeta-impl"),
		"an unlisted label must keep a stable hue")
}

// A dispatch goes by the label it asked for until its result names the
// subagent, and from then on by that name, which its report shares.
func TestDispatchAdoptsTheNameItWasGiven(t *testing.T) {
	t.Parallel()
	sty := styles.CharmtonePantera()
	item := NewToolMessageItem(&sty, "msg-1", message.ToolCall{
		ID:       "call-1",
		Name:     agent.SubagentToolName,
		Input:    `{"prompt":"look","label":"audit"}`,
		Finished: true,
	}, nil, false, os.TempDir())
	dispatch := item.(*AgentToolMessageItem)
	require.Equal(t, "audit", dispatch.DispatchLabel())

	dispatch.SetResult(&message.ToolResult{
		ToolCallID: "call-1",
		Content:    `Started subagent "xochitl-audit".`,
		Metadata:   `{"label":"xochitl-audit"}`,
	})
	require.Equal(t, "xochitl-audit", dispatch.DispatchLabel())
	require.Contains(t, renderPlain(t, dispatch)[0], "Xóchitl")
}

// A finished subagent dispatch renders as one line naming the subagent
// and its task: the row carries no body, because the child session it
// navigates to holds the detail.
func TestDispatchRowRendersOneLine(t *testing.T) {
	t.Parallel()
	sty := styles.CharmtonePantera()
	item := NewToolMessageItem(&sty, "m", message.ToolCall{
		ID: "c", Name: agent.SubagentToolName, Input: `{"prompt":"look","label":"r"}`, Finished: true,
	}, &message.ToolResult{ToolCallID: "c", Metadata: `{"label":"betty-r"}`}, false, os.TempDir()).(*AgentToolMessageItem)

	lines := renderPlain(t, item)
	require.Len(t, lines, 1)
	require.Contains(t, lines[0], "Betty")
	require.Contains(t, lines[0], "look")
}

// A running dispatch keeps its identity row: name, latest action, and
// model on one line, with the pending glyph rather than a body.
func TestSubagentRowIsOneLineWhenRunning(t *testing.T) {
	t.Parallel()
	sty := styles.CharmtonePantera()
	got := SubagentRow(&sty, ToolStatusRunning, "betty-store", "reading internal/session/store.go", "anthropic/haiku-4.5", 80, &ToolRenderOpts{})
	plain := ansi.Strip(got)
	require.NotContains(t, plain, "\n")
	require.Contains(t, plain, "Betty")
	require.Contains(t, plain, "store")
	require.Contains(t, plain, "reading internal/session/store.go")
	require.Contains(t, plain, "anthropic/haiku-4.5")
	require.LessOrEqual(t, ansi.StringWidth(plain), 80)
}

// A finished dispatch row shows its final description and model on one
// line.
func TestSubagentRowShowsDescriptionAndModelWhenDone(t *testing.T) {
	t.Parallel()
	sty := styles.CharmtonePantera()
	got := SubagentRow(&sty, ToolStatusSuccess, "betty-store", "found 1 race", "anthropic/gpt-5", 90, &ToolRenderOpts{})
	plain := ansi.Strip(got)
	require.NotContains(t, plain, "\n")
	require.Contains(t, plain, "Betty")
	require.Contains(t, plain, "found 1 race")
	require.Contains(t, plain, "anthropic/gpt-5")
}

// Expansion and a narrow width must not make the row wrap: expanded
// parameters truncate and multiline descriptions collapse.
func TestSubagentRowStaysOneLineWhenExpandedAtNarrowWidth(t *testing.T) {
	t.Parallel()
	sty := styles.CharmtonePantera()
	got := SubagentRow(&sty, ToolStatusSuccess, "betty-store",
		"first line\nsecond line with enough extra text to wrap far past a narrow pane",
		"anthropic/claude-haiku-4-5-20251001", 48,
		&ToolRenderOpts{ExpandedContent: true})
	plain := ansi.Strip(got)
	require.NotContains(t, plain, "\n")
	require.Contains(t, plain, "Betty")
	require.LessOrEqual(t, ansi.StringWidth(plain), 48)
}

// The agent item carries no nested tools: SessionNavigable is the only
// navigation surface it offers.
func TestAgentItemHasNoNestedTools(t *testing.T) {
	t.Parallel()
	sty := styles.CharmtonePantera()
	item := NewAgentToolMessageItem(&sty, message.ToolCall{
		ID: "c", Name: agent.SubagentToolName, Input: `{"prompt":"look","label":"r"}`, Finished: true,
	}, nil, false)
	_, ok := any(item).(NestedToolContainer)
	require.False(t, ok)
}

// Reopening a finished dispatch clears its stale report, so the row
// returns to the running state instead of the old outcome.
func TestMarkDispatchRunningClearsStaleReport(t *testing.T) {
	t.Parallel()
	sty := styles.CharmtonePantera()
	item := NewToolMessageItem(&sty, "m", message.ToolCall{
		ID: "c", Name: agent.SubagentToolName, Input: `{"prompt":"look","label":"r"}`, Finished: true,
	}, &message.ToolResult{ToolCallID: "c", Metadata: `{"label":"betty-r"}`}, false, os.TempDir()).(*AgentToolMessageItem)

	item.SetReport(message.SubAgentReport{Label: "betty-r", Output: "old result"})
	require.True(t, item.HasReport())

	item.MarkDispatchRunning()
	require.False(t, item.HasReport())
	require.Nil(t, item.Report())

	status, ok := item.DispatchStatus()
	require.True(t, ok)
	require.True(t, status.Running)
}
