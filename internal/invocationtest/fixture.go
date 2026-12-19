// Package invocationtest prepares synthetic provider transcripts for lookup tests.
package invocationtest

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"

	"go.kenn.io/agentsview/internal/db"
	"go.kenn.io/agentsview/internal/ingest"
	"go.kenn.io/agentsview/internal/parser"
)

// Transcript returns the native session ID and a batch ready for storage.
func Transcript(t *testing.T, agent parser.AgentType) (string, db.SessionBatchWrite) {
	t.Helper()
	name := string(agent)
	raw := "invocation-" + name
	id := name + ":" + raw
	data, err := os.ReadFile(filepath.Join("..", "parser", "testdata", "invocation", name+".jsonl"))
	require.NoError(t, err)
	path := filepath.Join(t.TempDir(), "session.jsonl")
	require.NoError(t, os.WriteFile(path, data, 0o600))
	provider, ok := parser.NewProvider(agent, parser.ProviderConfig{Roots: []string{filepath.Dir(path)}, Machine: "fixture"})
	require.True(t, ok)
	outcome, err := provider.Parse(t.Context(), parser.ParseRequest{Source: parser.SourceRef{Provider: agent, Key: path, DisplayPath: path, ProjectHint: "example", Opaque: parser.JSONLSource{Root: filepath.Dir(path), Path: path}}})
	require.NoError(t, err)
	require.Len(t, outcome.Results, 1)
	parsed := outcome.Results[0].Result.Messages
	messages, err := ingest.ConvertMessagesContext(t.Context(), id, agent, parsed, nil)
	require.NoError(t, err)

	// Advance the transcript high-water mark independently of the call end times.
	messages = append(messages, db.Message{SessionID: id, Ordinal: len(messages), Role: "assistant", Timestamp: "2026-01-01T10:00:09.100Z", Content: "done"})
	return raw, db.SessionBatchWrite{
		Session:  db.Session{ID: id, Project: "example", Machine: "fixture", Agent: name, MessageCount: len(messages), DataVersion: 237},
		Messages: messages, DataVersion: 237,
	}
}
