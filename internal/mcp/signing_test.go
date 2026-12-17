package mcp

import (
	"encoding/json/v2"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"go.kenn.io/agentsview/internal/service"
	"go.kenn.io/agentsview/internal/servicehttp"
)

func TestReaderCapabilityRegistersRecallTool(t *testing.T) {
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		if r.URL.Path == "/api/v1/recall/query" {
			assert.Equal(t, http.MethodPost, r.Method)
			var query service.RecallQuery
			assert.NoError(t, json.UnmarshalRead(r.Body, &query))
			assert.Equal(t, "crates", query.Query)
			assert.True(t, query.SkipRecording)
			_, _ = w.Write([]byte(`{"mode":"lexical","entries":[{"id":"apple","source_session_id":"source","evidence":[{"snippet":"Inspect crates"}]}]}`))
			return
		}
		w.Header().Set("X-Agentsview-Recall-Queries", "non-recording")
		_, _ = w.Write([]byte(`{"api_version":4,"read_only":true}`))
	}))
	defer ts.Close()
	caps, err := servicehttp.ProbeHTTPServerCapabilities(t.Context(), ts.URL, "test")
	require.NoError(t, err)
	srv := newServer(ServeOptions{Service: servicehttp.NewHTTPBackendForServer(ts.URL, "test", caps)})
	serverSession, clientSession := newInMemoryPair(t, srv)
	tools, err := clientSession.ListTools(t.Context(), nil)
	require.NoError(t, err)
	names := make([]string, 0, len(tools.Tools))
	for _, tool := range tools.Tools {
		names = append(names, tool.Name)
	}
	assert.Contains(t, names, ToolQueryRecall)
	assert.Contains(t, names, ToolListRecall)
	result, err := clientSession.CallTool(t.Context(), callParams(ToolQueryRecall, map[string]any{"query": "crates"}))
	require.NoError(t, err)
	require.False(t, result.IsError)
	raw, err := json.Marshal(result.StructuredContent)
	require.NoError(t, err)
	var output queryRecallOut
	require.NoError(t, json.Unmarshal(raw, &output))
	require.Len(t, output.Entries, 1)
	assert.Equal(t, "apple", output.Entries[0].ID)
	require.Len(t, output.Entries[0].Evidence, 1)
	assert.Equal(t, "Inspect crates", output.Entries[0].Evidence[0].Snippet)
	require.NoError(t, clientSession.Close())
	require.NoError(t, serverSession.Wait())
}
