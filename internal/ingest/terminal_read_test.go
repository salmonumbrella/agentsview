package ingest_test

import (
	"fmt"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"go.kenn.io/agentsview/internal/db"
	"go.kenn.io/agentsview/internal/ingest"
)

// Error text on another terminal's screen says nothing about the session that
// read it.
func TestTerminalReadOutputDoesNotCountAsFailure(t *testing.T) {
	compute := func(count int, output string) db.SessionSignalUpdate {
		messages := make([]db.Message, count)
		for i := range messages {
			messages[i] = db.Message{
				Ordinal: i, Role: "assistant", HasToolUse: true,
				ToolCalls: []db.ToolCall{{
					ToolUseID: fmt.Sprintf("call-%d", i),
					ToolName:  "Bash", Category: "Bash",
					InputJSON:     `{"command":"hc read t7"}`,
					ResultContent: output,
				}},
			}
		}
		return ingest.ComputeSignalsFromMessages(db.Session{ID: "session-a"}, messages)
	}

	for _, count := range []int{6, 12} {
		t.Run(fmt.Sprintf("%d reads", count), func(t *testing.T) {
			clean := compute(count, "ready\n")
			got := compute(count, "zsh: kitectl: command not found\n")

			assert.Zero(t, got.ToolFailureSignalCount)
			assert.Zero(t, got.QualitySignals.RunawayToolLoopCount)
			require.NotNil(t, clean.HealthScore)
			require.NotNil(t, got.HealthScore)
			assert.Equal(t, *clean.HealthScore, *got.HealthScore)
			assert.Equal(t, clean.HealthGrade, got.HealthGrade)
		})
	}
}
