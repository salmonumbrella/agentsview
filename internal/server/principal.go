package server

import (
	"context"

	"go.kenn.io/agentsview/internal/requestsign"
	"go.kenn.io/agentsview/internal/service"
)

func callerPrincipal(ctx context.Context) string {
	tokenFP, _ := ctx.Value(ctxKeyTokenFingerprint).(string)
	if tokenFP == "" {
		return "anonymous"
	}
	if id, keyFP := requestsign.KeyFromContext(ctx); id != "" {
		return "reader:" + id + ":" + keyFP + ":" + tokenFP
	}
	return "bearer:" + tokenFP
}

// InvocationIdentity returns the server's archive and the credentials admitted
// for this request. The identity route and lookup pair check share this function.
func (s *Server) InvocationIdentity(ctx context.Context) (*service.InvocationIdentity, error) {
	return s.sessions.InvocationIdentity(service.WithPrincipal(ctx, callerPrincipal(ctx)))
}
