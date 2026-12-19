package server

import (
	"context"
	"errors"
	"net/http"

	"github.com/danielgtaylor/huma/v2"
	"go.kenn.io/agentsview/internal/db"
	"go.kenn.io/agentsview/internal/service"
)

func (s *Server) registerInvocationIdentityRoutes() {
	group := huma.NewGroup(s.api, "/api/v1")
	configureRouteGroup(group, "Invocations")
	registerRoute(group, http.MethodGet, "/invocations/identity", "Get invocation archive and caller identity", s.humaInvocationIdentity,
		func(op *huma.Operation) { op.Metadata = map[string]any{"invocationIdentity": true} })
}

func (s *Server) humaInvocationIdentity(ctx context.Context, _ *emptyInput) (*jsonOutput[service.InvocationIdentity], error) {
	identity, err := s.InvocationIdentity(ctx)
	if errors.Is(err, db.ErrArchiveIDMissing) {
		return nil, apiError(http.StatusServiceUnavailable, "archive identity unavailable")
	}
	if err != nil {
		return nil, apiError(http.StatusInternalServerError, "invocation identity failed")
	}
	return &jsonOutput[service.InvocationIdentity]{Body: *identity}, nil
}
