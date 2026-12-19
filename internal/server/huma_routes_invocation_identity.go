package server

import (
	"context"
	"errors"
	"net/http"

	"go.kenn.io/agentsview/internal/db"
	"go.kenn.io/agentsview/internal/service"
)

func (s *Server) humaInvocationIdentity(ctx context.Context, _ *emptyInput) (*jsonOutput[service.InvocationIdentity], error) {
	identity, err := s.InvocationIdentity(ctx)
	if errors.Is(err, db.ErrArchiveIDMissing) || errors.Is(err, context.DeadlineExceeded) {
		return nil, apiError(http.StatusServiceUnavailable, "archive identity unavailable")
	}
	if err != nil {
		return nil, apiError(http.StatusInternalServerError, "invocation identity failed")
	}
	return &jsonOutput[service.InvocationIdentity]{Body: *identity}, nil
}
