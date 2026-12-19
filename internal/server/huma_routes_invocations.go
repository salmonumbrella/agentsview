package server

import (
	"bytes"
	"context"
	"encoding/json/v2"
	"errors"
	"io"
	"net"
	"net/http"
	"strings"

	"github.com/danielgtaylor/huma/v2"

	"go.kenn.io/agentsview/internal/db"
	"go.kenn.io/agentsview/internal/service"
)

const invocationModelPath = "/api/v1/invocations/model"

const invocationModelBodyLimit = 4096

type invocationModelBody struct {
	service.InvocationModelRequest
	ArchiveID string `json:"archive_id,omitempty" minLength:"1" dependentRequired:"principal"`
	Principal string `json:"principal,omitempty" minLength:"1" dependentRequired:"archive_id"`
}

type invocationModelInput struct {
	Body invocationModelBody
}

func (s *Server) registerInvocationRoutes() {
	group := huma.NewGroup(s.api, "/api/v1")
	configureRouteGroup(group, "Invocations")
	registerRoute(group, http.MethodGet, "/invocations/identity", "Get invocation archive and caller identity", s.humaInvocationIdentity,
		s.humaTimeout(), fixedInvocationErrors("invocation identity request failed"))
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

// Set the cache policy before either listener can reject credentials.
func invocationCachePolicy(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/api/v1/invocations/identity" || r.URL.Path == invocationModelPath {
			w.Header().Set("Cache-Control", "no-store")
		}
		next.ServeHTTP(w, r)
	})
}

// Decode object members before Huma can fold names or conflate null with
// omission. JSON v2 rejects duplicate names, including escaped equivalents.
func invocationBinding(body []byte) (*service.InvocationIdentity, error) {
	var fields map[string]any
	if err := json.Unmarshal(body, &fields); err != nil || fields == nil {
		return nil, service.ErrInvalidInvocationModelRequest
	}
	for key := range fields {
		if (strings.EqualFold(key, "archive_id") && key != "archive_id") || (strings.EqualFold(key, "principal") && key != "principal") {
			return nil, service.ErrInvalidInvocationModelRequest
		}
	}
	archive, hasArchive := fields["archive_id"]
	principal, hasPrincipal := fields["principal"]
	if !hasArchive && !hasPrincipal {
		return nil, nil
	}
	id, _ := archive.(string)
	caller, _ := principal.(string)
	if id == "" || caller == "" {
		return nil, service.ErrInvalidInvocationModelRequest
	}
	return &service.InvocationIdentity{ArchiveID: id, Principal: caller}, nil
}

func (s *Server) invocationPairMiddleware(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodPost && r.URL.Path == invocationModelPath && !s.checkInvocationPair(w, r) {
			return
		}
		next.ServeHTTP(w, r)
	})
}

// Check the pair before access logging, freshness waits and session reads.
func (s *Server) checkInvocationPair(w http.ResponseWriter, r *http.Request) bool {
	body, err := io.ReadAll(io.LimitReader(r.Body, invocationModelBodyLimit+1))
	if len(body) > invocationModelBodyLimit {
		writeError(w, http.StatusRequestEntityTooLarge, "invalid invocation model request")
		return false
	}
	if err != nil {
		status := http.StatusInternalServerError
		if _, ok := errors.AsType[*http.MaxBytesError](err); ok {
			status = http.StatusRequestEntityTooLarge
		} else if timeout, ok := errors.AsType[net.Error](err); ok && timeout.Timeout() {
			status = http.StatusRequestTimeout
		}
		writeError(w, status, "invalid invocation model request")
		return false
	}
	expected, err := invocationBinding(body)
	if err != nil {
		writeError(w, http.StatusBadRequest, "invalid invocation model request")
		return false
	}
	r.Body = io.NopCloser(bytes.NewReader(body))
	if expected == nil {
		return true
	}
	ctx := r.Context()
	if s.cfg.WriteTimeout > 0 {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, s.cfg.WriteTimeout)
		defer cancel()
	}
	actual, err := s.InvocationIdentity(ctx)
	if err != nil {
		writeError(w, http.StatusServiceUnavailable, "archive identity unavailable")
		return false
	}
	if *expected != *actual {
		writeJSON(w, http.StatusOK, service.InvocationModelResult{State: "unavailable", Reason: service.InvocationReasonArchiveMismatch})
		return false
	}
	return true
}
