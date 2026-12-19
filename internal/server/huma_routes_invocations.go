package server

import (
	"bytes"
	"context"
	"encoding/json/v2"
	"errors"
	"io"
	"net/http"

	"github.com/danielgtaylor/huma/v2"

	"go.kenn.io/agentsview/internal/db"
	"go.kenn.io/agentsview/internal/service"
)

const invocationModelPath = "/api/v1/invocations/model"

const invocationModelBodyLimit = 4096

type invocationModelBody struct {
	service.InvocationModelRequest
	ArchiveID string `json:"archive_id,omitempty"`
	Principal string `json:"principal,omitempty"`
}

type invocationModelInput struct {
	Body invocationModelBody
}

func (s *Server) registerInvocationRoutes() {
	group := huma.NewGroup(s.api, "/api/v1")
	configureRouteGroup(group, "Invocations")
	registerRoute(group, http.MethodPost, "/invocations/model", "Look up recorded invocation model", s.humaInvocationModel, s.humaTimeout(), maxBodyBytes(invocationModelBodyLimit), fixedInvocationErrors("invalid invocation model request"))
}

func (s *Server) humaInvocationModel(ctx context.Context, in *invocationModelInput) (*jsonOutput[*service.InvocationModelResult], error) {
	in.Body.ArchiveStale, _ = ctx.Value(ctxKeyArchiveStale).(bool)
	result, err := s.sessions.InvocationModel(ctx, in.Body.InvocationModelRequest)
	if errors.Is(err, service.ErrInvalidInvocationModelRequest) {
		return nil, apiError(http.StatusBadRequest, "invalid invocation model request")
	}
	if errors.Is(err, context.Canceled) {
		return nil, nil
	}
	if errors.Is(err, context.DeadlineExceeded) {
		return nil, apiError(http.StatusGatewayTimeout, "invocation model lookup timed out")
	}
	if errors.Is(err, db.ErrDataPreparing) {
		return nil, serverError(err)
	}
	if err != nil {
		return nil, apiError(http.StatusInternalServerError, "invocation model lookup failed")
	}
	return &jsonOutput[*service.InvocationModelResult]{Body: result}, nil
}

// fixedInvocationErrors also covers validation failures before the handler runs.
func fixedInvocationErrors(message string) func(*huma.Operation) {
	return func(op *huma.Operation) {
		if op.Metadata == nil {
			op.Metadata = map[string]any{}
		}
		op.Metadata["invocationFixedErrors"] = message
	}
}

// checkInvocationPair runs before freshness work. Leave validation to Huma,
// including the extra byte it needs to distinguish oversized requests.
func (s *Server) checkInvocationPair(w http.ResponseWriter, r *http.Request) bool {
	body, err := io.ReadAll(http.MaxBytesReader(w, r.Body, invocationModelBodyLimit+1))
	if err != nil && len(body) <= invocationModelBodyLimit {
		writeError(w, http.StatusBadRequest, "invalid invocation model request")
		return false
	}
	r.Body = io.NopCloser(bytes.NewReader(body))
	if len(body) > invocationModelBodyLimit {
		return true
	}
	// Pointers distinguish omitted fields from explicitly supplied empty strings.
	var expected struct {
		ArchiveID *string `json:"archive_id"`
		Principal *string `json:"principal"`
	}
	if json.Unmarshal(body, &expected) != nil || (expected.ArchiveID == nil && expected.Principal == nil) {
		return true
	}
	actual, err := s.InvocationIdentity(r.Context())
	if err != nil || (expected.ArchiveID != nil && *expected.ArchiveID != actual.ArchiveID) ||
		(expected.Principal != nil && *expected.Principal != actual.Principal) {
		writeJSON(w, http.StatusOK, service.InvocationModelResult{State: "unavailable", Reason: service.InvocationReasonArchiveMismatch})
		return false
	}
	return true
}
