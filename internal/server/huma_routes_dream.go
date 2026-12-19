package server

import (
	"context"
	"errors"
	"net/http"

	"github.com/danielgtaylor/huma/v2"

	"go.kenn.io/agentsview/internal/db"
	"go.kenn.io/agentsview/internal/dream"
	"go.kenn.io/agentsview/internal/service"
)

func (s *Server) registerDreamRoutes() {
	group := huma.NewGroup(s.api, "/api/v1/dream")
	configureRouteGroup(group, "Dream")
	s.get(group, "/digest", "Get a machine's dream digest", s.humaDreamDigest)
	s.get(group, "/findings", "List findings from a machine's dream digest", s.humaDreamFindings)
	s.postLong(group, "/run", "Build a machine's dream digest", s.humaRunDream)
}

type dreamReadInput struct {
	Machine string `query:"machine" required:"true" doc:"Exact machine identity"`
	Date    string `query:"date" doc:"Digest date (YYYY-MM-DD). Omit for the latest stored digest for this machine."`
}

type dreamRunRequest struct {
	Machine string `json:"machine" doc:"Exact machine identity"`
	Date    string `json:"date,omitempty" doc:"Complete local date (YYYY-MM-DD). Omit for yesterday."`
}

type dreamRunInput struct {
	Body dreamRunRequest
}

func (s *Server) readDreamDigest(ctx context.Context, in *dreamReadInput) (dream.Digest, error) {
	reader, ok := s.db.(service.DreamReader)
	if !ok || s.rawSyncTenant != "" {
		return dream.Digest{}, apiError(http.StatusNotImplemented, "this archive does not store dream digests")
	}
	digest, err := service.ReadDreamDigest(ctx, reader, in.Machine, in.Date)
	return digest, dreamRouteError(err)
}

func (s *Server) humaDreamDigest(ctx context.Context, in *dreamReadInput) (*jsonOutput[dream.Digest], error) {
	digest, err := s.readDreamDigest(ctx, in)
	if err != nil {
		return nil, err
	}
	return &jsonOutput[dream.Digest]{Body: digest}, nil
}

func (s *Server) humaDreamFindings(ctx context.Context, in *dreamReadInput) (*jsonOutput[service.DreamFindings], error) {
	digest, err := s.readDreamDigest(ctx, in)
	if err != nil {
		return nil, err
	}
	return &jsonOutput[service.DreamFindings]{Body: service.DreamFindingsFromDigest(digest)}, nil
}

func (s *Server) humaRunDream(ctx context.Context, in *dreamRunInput) (*jsonOutput[dream.Digest], error) {
	if !s.archiveReviewRunAllowed(ctx) {
		return nil, apiError(http.StatusForbidden, "dream runs require auth or a localhost request")
	}
	s.mu.RLock()
	cfg := s.cfg
	s.mu.RUnlock()
	store := s.LocalDreamStore()
	if store == nil || cfg.HostedRawMode() {
		return nil, apiError(http.StatusNotImplemented, "dream runs require a writable SQLite archive")
	}
	if err := service.ValidateDreamScope(in.Body.Machine, in.Body.Date); err != nil {
		return nil, dreamRouteError(err)
	}
	if err := s.rejectWriterClosedWrite(); err != nil {
		return nil, err
	}
	opts := cfg.DreamOptions()
	if !opts.Enabled {
		return nil, dreamRouteError(dream.ErrDisabled)
	}
	if s.DreamArchivePending(ctx) {
		return nil, apiError(http.StatusConflict, "archive ingestion is incomplete; retry after it finishes")
	}
	digest, err := dream.Run(ctx, store, opts, in.Body.Machine, in.Body.Date)
	if err != nil {
		return nil, dreamRouteError(err)
	}
	return &jsonOutput[dream.Digest]{Body: digest}, nil
}

// LocalDreamStore applies the daemon's write barrier to snapshot persistence.
func (s *Server) LocalDreamStore() dream.Store {
	local, ok := s.db.(*db.DB)
	if !ok || local.ReadOnly() {
		return nil
	}
	return dreamArchive{DB: local, server: s}
}

type dreamArchive struct {
	*db.DB
	server *Server
}

// SaveDreamDigest waits only as long as the caller can hold its dream lock.
// Candidate reads and provider calls run outside the archive write barrier.
func (a dreamArchive) SaveDreamDigest(ctx context.Context, digest dream.Digest) error {
	return a.server.syncEngineForLocal(ctx, a.DB).RunExclusiveCtx(ctx, func() error {
		return a.DB.SaveDreamDigest(ctx, digest)
	})
}

// DreamArchivePending guards immutable snapshots against unfinished ingestion.
func (s *Server) DreamArchivePending(ctx context.Context) bool {
	s.mu.RLock()
	noSync := s.cfg.NoSync
	s.mu.RUnlock()
	return s.archiveStale() || s.scopedUpgradePending(ctx) ||
		(!noSync && (s.syncPending() || (s.engine != nil && !s.engine.StartupReconciled())))
}

func dreamRouteError(err error) error {
	switch {
	case err == nil:
		return nil
	case errors.Is(err, service.ErrDreamDigestNotFound):
		return apiError(http.StatusNotFound, err.Error())
	case errors.Is(err, dream.ErrInvalidInput):
		return apiError(http.StatusBadRequest, err.Error())
	case errors.Is(err, dream.ErrDisabled):
		return apiError(http.StatusServiceUnavailable, "dream is disabled; set [dream] enabled = true and restart AgentsView")
	case errors.Is(err, db.ErrArchiveContentExcluded):
		return apiError(http.StatusNotImplemented, "dream runs require an archive that stores derived text")
	case errors.Is(err, db.ErrWriterClosed):
		return writerClosedError(false)
	}
	if handled := handleHumaContextError(err); handled != nil {
		return handled
	}
	return internalError("dream", err)
}
