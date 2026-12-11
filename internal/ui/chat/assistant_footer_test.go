package chat

import (
	"strings"
	"testing"
	"time"

	"github.com/charmbracelet/crush/internal/config"
	"github.com/charmbracelet/crush/internal/csync"
	"github.com/charmbracelet/crush/internal/message"
	"github.com/charmbracelet/crush/internal/ui/styles"
	"github.com/stretchr/testify/require"
)

func footerMessage(reason message.FinishReason) *message.Message {
	return &message.Message{
		ID:        "info",
		Role:      message.Assistant,
		Provider:  "test",
		Model:     "model-id",
		ModelName: "Model Name",
		Parts: []message.ContentPart{message.Finish{
			Reason:       reason,
			Time:         10,
			Agent:        "coder",
			DurationMs:   2000,
			OutputTokens: 100,
		}},
	}
}

func renderFooter(t *testing.T, msg *message.Message, width int) string {
	t.Helper()
	sty := styles.CharmtonePantera()
	cfg := &config.Config{Providers: csync.NewMap[string, config.ProviderConfig]()}
	item := NewAssistantInfoItem(&sty, msg, cfg, time.Unix(7, 0)).(*AssistantInfoItem)
	return stripStyle(item.renderContent(width))
}

func TestAssistantFooterShowsTokensAndDuration(t *testing.T) {
	t.Parallel()

	out := renderFooter(t, footerMessage(message.FinishReasonEndTurn), 80)
	require.Contains(t, out, "▸")
	require.Contains(t, out, "tokens")
	require.Contains(t, out, "in 3s")
	require.NotContains(t, out, "coder")
	require.NotContains(t, out, "Model Name")
	require.NotContains(t, out, "tok/s")
	require.NotContains(t, out, "interrupted")
}

func TestAssistantFooterStaysOneLineAtNarrowWidths(t *testing.T) {
	t.Parallel()

	msg := footerMessage(message.FinishReasonEndTurn)
	for _, width := range []int{20, 30, 80} {
		out := renderFooter(t, msg, width)
		require.Contains(t, out, "tokens")
		require.NotContains(t, out, "Model Name")
		require.NotContains(t, out, "\n")
	}
}

func TestAssistantFooterMarksInterrupted(t *testing.T) {
	t.Parallel()

	out := renderFooter(t, footerMessage(message.FinishReasonCanceled), 80)
	require.Contains(t, out, "interrupted")
	require.NotContains(t, strings.ToLower(out), "canceled")
}
