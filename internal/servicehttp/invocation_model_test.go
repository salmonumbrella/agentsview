package servicehttp

import (
	"net/http"
	"strconv"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"go.kenn.io/agentsview/internal/service"
)

func TestInvocationModelTransport(t *testing.T) {
	for _, version := range []int{79, 80} {
		t.Run(strconv.Itoa(version), func(t *testing.T) {
			srv, requests := fixedServer(t, http.StatusOK, `{"state":"recorded","agent":"codex","model":"example-model","matched_by":"call_id"}`)
			backend := NewHTTPBackendForServer(srv.URL, "", HTTPServerCapabilities{APIVersion: version})
			result, err := backend.InvocationModel(t.Context(), service.InvocationModelRequest{Agent: "codex", SessionID: "example", At: "2026-01-01T10:00:01.500Z", CallID: "call"})
			if version < 80 {
				require.Error(t, err)
				assert.Zero(t, requests.Load())
				return
			}
			require.NoError(t, err)
			assert.Equal(t, "example-model", result.Model)
			assert.Equal(t, "call_id", result.MatchedBy)
		})
	}
}
