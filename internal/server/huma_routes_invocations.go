package server

import (
	"context"
	"errors"
	"net/http"

	"github.com/danielgtaylor/huma/v2"

	"go.kenn.io/agentsview/internal/db"
	"go.kenn.io/agentsview/internal/service"
)

const invocationModelPath = "/api/v1/invocations/model"

type invocationModelInput struct {
	Body service.InvocationModelRequest
}

func (s *Server) registerInvocationRoutes() {
	group := huma.NewGroup(s.api, "/api/v1")
	configureRouteGroup(group, "Invocations")
	registerRoute(group, http.MethodPost, "/invocations/model", "Look up recorded invocation model", s.humaInvocationModel, s.humaTimeout(), maxBodyBytes(4096), fixedInvocationErrors)
}

func (s *Server) humaInvocationModel(ctx context.Context, in *invocationModelInput) (*jsonOutput[*service.InvocationModelResult], error) {
	in.Body.ArchiveStale, _ = ctx.Value(ctxKeyArchiveStale).(bool)
	result, err := s.sessions.InvocationModel(ctx, in.Body)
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
func fixedInvocationErrors(op *huma.Operation) {
	if op.Metadata == nil {
		op.Metadata = map[string]any{}
	}
	op.Metadata["invocationFixedErrors"] = true
}
