package servicehttp

import (
	"io"
	"net/http"
	"net/http/httptest"
	"strconv"
	"sync/atomic"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"go.kenn.io/agentsview/internal/service"
)

func TestInvocationModelTransport(t *testing.T) {
	for _, version := range []int{79, 80} {
		t.Run(strconv.Itoa(version), func(t *testing.T) {
			var requests atomic.Int32
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				requests.Add(1)
				assert.Equal(t, "POST", r.Method)
				assert.Equal(t, "/api/v1/invocations/model", r.URL.Path)
				body, err := io.ReadAll(r.Body)
				assert.NoError(t, err)
				assert.JSONEq(t, `{"agent":"codex","session_id":"example","at":"2026-01-01T10:00:01.500Z","call_id":"call"}`, string(body))
				w.Header().Set("Content-Type", "application/json")
				_, _ = io.WriteString(w, `{"state":"recorded","agent":"codex","model":"example-model","matched_by":"window"}`)
			}))
			t.Cleanup(srv.Close)
			backend := NewHTTPBackendForServer(srv.URL, "", HTTPServerCapabilities{APIVersion: version})
			result, err := backend.InvocationModel(t.Context(), service.InvocationModelRequest{Agent: "codex", SessionID: "example", At: "2026-01-01T10:00:01.500Z", CallID: "call"})
			if version < 80 {
				require.Error(t, err)
				assert.Zero(t, requests.Load())
				return
			}
			require.NoError(t, err)
			assert.Equal(t, int32(1), requests.Load())
			assert.Equal(t, "example-model", result.Model)
			assert.Equal(t, "window", result.MatchedBy)
			// API 80 supports legacy lookups but cannot enforce a binding.
			_, err = backend.InvocationModel(t.Context(), service.InvocationModelRequest{
				Agent: "codex", SessionID: "example", At: "2026-01-01T10:00:01.500Z",
				ExpectedIdentity: &service.InvocationIdentity{ArchiveID: "archive-one", Principal: "anonymous"},
			})
			require.Error(t, err)
			assert.Equal(t, int32(1), requests.Load())
		})
	}
}
