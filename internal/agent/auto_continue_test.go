package agent

import (
	"testing"

	"charm.land/fantasy"
	"github.com/charmbracelet/crush/internal/message"
)

func emberNarration(reason message.FinishReason, out int64, text string) *message.Message {
	return &message.Message{
		Role:  message.Assistant,
		Parts: []message.ContentPart{message.TextContent{Text: text}, message.Finish{Reason: reason, OutputTokens: out}},
	}
}

func TestIsContinuationPrompt(t *testing.T) {
	yes := []string{
		"continue", "Continue.", "continue ", "go on", "keep going",
		"proceed", "resume", "CONTINUE", autoContinuePrompt,
	}
	for _, p := range yes {
		if !isContinuationPrompt(p) {
			t.Errorf("expected continuation prompt for %q", p)
		}
	}
	no := []string{"", "what is 2+2", "continue building the whole thing", "please stop"}
	for _, p := range no {
		if isContinuationPrompt(p) {
			t.Errorf("did not expect continuation prompt for %q", p)
		}
	}
}

func TestTurnHadToolCalls(t *testing.T) {
	if turnHadToolCalls(nil) {
		t.Fatal("nil result must report no tool calls")
	}
	if turnHadToolCalls(&fantasy.AgentResult{Steps: []fantasy.StepResult{makeEmptyStep()}}) {
		t.Fatal("text-only step must report no tool calls")
	}
	if !turnHadToolCalls(&fantasy.AgentResult{Steps: []fantasy.StepResult{makeToolStep("read", "{}", "ok")}}) {
		t.Fatal("tool step must report a tool call")
	}
}

func TestShouldAutoContinue(t *testing.T) {
	toolWork := &fantasy.AgentResult{Steps: []fantasy.StepResult{makeToolStep("read", "{}", "ok")}}
	textOnly := &fantasy.AgentResult{Steps: []fantasy.StepResult{makeEmptyStep()}}

	tests := []struct {
		name      string
		agent     *sessionAgent
		call      SessionAgentCall
		assistant *message.Message
		result    *fantasy.AgentResult
		want      bool
	}{
		{
			name:      "mid-task narration after tool work",
			agent:     &sessionAgent{autoContinue: true},
			assistant: emberNarration(message.FinishReasonEndTurn, 15, "Root cause confirmed, now designing the fix."),
			result:    toolWork,
			want:      true,
		},
		{
			name:      "short answer to a fresh question",
			agent:     &sessionAgent{autoContinue: true},
			call:      SessionAgentCall{Prompt: "what is 2+2"},
			assistant: emberNarration(message.FinishReasonEndTurn, 15, "4"),
			result:    textOnly,
			want:      false,
		},
		{
			name:      "short reply to user continue",
			agent:     &sessionAgent{autoContinue: true},
			call:      SessionAgentCall{Prompt: "continue"},
			assistant: emberNarration(message.FinishReasonEndTurn, 15, "Continuing, writing peek.go now."),
			result:    textOnly,
			want:      true,
		},
		{
			name:      "long answer is not continued",
			agent:     &sessionAgent{autoContinue: true},
			assistant: emberNarration(message.FinishReasonEndTurn, 500, "a real long answer"),
			result:    toolWork,
			want:      false,
		},
		{
			name:      "tool_use finish is not continued",
			agent:     &sessionAgent{autoContinue: true},
			assistant: emberNarration(message.FinishReasonToolUse, 15, "calling read"),
			result:    toolWork,
			want:      false,
		},
		{
			name:      "channel turn is not continued",
			agent:     &sessionAgent{autoContinue: true},
			call:      SessionAgentCall{Channel: "signal"},
			assistant: emberNarration(message.FinishReasonEndTurn, 15, "narration"),
			result:    toolWork,
			want:      false,
		},
		{
			name:      "headless run is not continued",
			agent:     &sessionAgent{autoContinue: true},
			call:      SessionAgentCall{NonInteractive: true},
			assistant: emberNarration(message.FinishReasonEndTurn, 15, "narration"),
			result:    toolWork,
			want:      false,
		},
		{
			name:      "subagent is not continued",
			agent:     &sessionAgent{autoContinue: true, isSubAgent: true},
			assistant: emberNarration(message.FinishReasonEndTurn, 15, "narration"),
			result:    toolWork,
			want:      false,
		},
		{
			name:      "disabled agent is not continued",
			agent:     &sessionAgent{},
			assistant: emberNarration(message.FinishReasonEndTurn, 15, "narration"),
			result:    toolWork,
			want:      false,
		},
		{
			name:      "budget exhausted is not continued",
			agent:     &sessionAgent{autoContinue: true},
			call:      SessionAgentCall{autoContinueCount: maxAutoContinues},
			assistant: emberNarration(message.FinishReasonEndTurn, 15, "narration"),
			result:    toolWork,
			want:      false,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := tt.agent.shouldAutoContinue(tt.call, tt.assistant, tt.result); got != tt.want {
				t.Fatalf("shouldAutoContinue = %v, want %v", got, tt.want)
			}
		})
	}
}
