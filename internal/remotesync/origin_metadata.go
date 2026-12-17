package remotesync

import (
	"context"
	"path/filepath"
	"slices"
	"strings"

	"go.kenn.io/agentsview/internal/config"
	"go.kenn.io/agentsview/internal/db"
	"go.kenn.io/agentsview/internal/parser"
	syncpkg "go.kenn.io/agentsview/internal/sync"
)

// OriginMetadataRequest requests originating-machine session identity snapshots
// from a remote source archive.
type OriginMetadataRequest struct {
	DatabaseID    string `json:"database_id,omitempty"`
	AfterRevision int64  `json:"after_revision,omitempty"`
}

// OriginMetadataResponse carries full or incremental originating-machine
// session identity snapshots from a remote source archive.
type OriginMetadataResponse struct {
	Available  bool                             `json:"available"`
	DatabaseID string                           `json:"database_id,omitempty"`
	Revision   int64                            `json:"revision"`
	Full       bool                             `json:"full,omitempty"`
	Sessions   []db.RemoteOriginSessionIdentity `json:"sessions,omitempty"`
}

// ServeCollectorOriginMetadata scopes HTTP and SSH responses to the same
// sources as the archive. Local identity exports still use ServeOriginMetadata.
func ServeCollectorOriginMetadata(
	ctx context.Context, cfg config.Config, database *db.DB, req OriginMetadataRequest,
) (OriginMetadataResponse, error) {
	if cfg.RemoteCollection != nil && len(cfg.RemoteCollection) == 0 {
		return OriginMetadataResponse{}, nil
	}
	// Exclusions can change without changing advertised roots. A full snapshot
	// avoids missing previously withheld identities when the scope widens.
	if cfg.RemoteCollection != nil {
		req = OriginMetadataRequest{}
	}
	resp, err := ServeOriginMetadata(ctx, cfg, database, req)
	if err != nil || cfg.RemoteCollection == nil || len(resp.Sessions) == 0 {
		return resp, err
	}
	targets, err := ResolveTargets(ctx, cfg)
	if err != nil {
		return OriginMetadataResponse{}, err
	}
	excluded := newForbiddenRootMatcher(targets.ForbiddenRoots)
	// Curated providers and Aider can have one target per session. Match
	// these exactly instead of scanning the whole file list for each row.
	files := make(map[string]bool)
	var roots []string
	for agent, dirs := range targets.Dirs {
		switch {
		case targets.isFileScoped(agent):
			for _, file := range targets.Files[agent] {
				files[filepath.Clean(file)] = true
			}
		case agent == parser.AgentAider:
			for _, file := range dirs {
				files[filepath.Clean(file)] = true
			}
		default:
			roots = append(roots, dirs...)
		}
	}
	for _, file := range targets.AllExtraFiles() {
		files[filepath.Clean(file)] = true
	}
	resp.Sessions = slices.DeleteFunc(resp.Sessions, func(session db.RemoteOriginSessionIdentity) bool {
		path := session.FilePath
		eligible := func(path string) bool {
			return path != "" && !excluded.within(path) && (files[filepath.Clean(path)] || slices.ContainsFunc(roots, func(root string) bool { return within(root, path) }))
		}
		if eligible(path) {
			return false
		}
		// A virtual member is recognized only when its container is a known
		// selected file. Literal hashes in directory names stay intact.
		if container, _, ok := parser.ParseVirtualSourcePath(path); ok && files[filepath.Clean(container)] {
			return !eligible(container) || excluded.within(path)
		}
		return true
	})
	return resp, nil
}

// ServeOriginMetadata returns originating-machine session identity snapshots
// recorded in the local archive. When database is nil (such as over SSH), it
// reads the configured archive file directly in read-only mode without creating
// or migrating it.
func ServeOriginMetadata(
	ctx context.Context,
	cfg config.Config,
	database *db.DB,
	req OriginMetadataRequest,
) (OriginMetadataResponse, error) {
	after := db.RemoteOriginMetadataCursor{
		DatabaseID: req.DatabaseID,
		Revision:   req.AfterRevision,
	}
	extraMachines := localOriginMachinesFromConfig(cfg)
	var (
		snap db.RemoteOriginMetadataSnapshot
		err  error
	)
	if database != nil {
		snap, err = database.LoadLocalOriginMetadata(ctx, after, extraMachines)
	} else {
		dbPath := strings.TrimSpace(cfg.DBPath)
		if dbPath == "" && strings.TrimSpace(cfg.DataDir) != "" {
			dbPath = filepath.Join(cfg.DataDir, "sessions.db")
		}
		snap, err = db.LoadLocalOriginMetadataFromPath(ctx, dbPath, after, extraMachines)
	}
	if err != nil {
		return OriginMetadataResponse{}, err
	}
	return OriginMetadataResponse{
		Available:  snap.Available,
		DatabaseID: snap.DatabaseID,
		Revision:   snap.Revision,
		Full:       snap.Full,
		Sessions:   snap.Sessions,
	}, nil
}

func localOriginMachinesFromConfig(cfg config.Config) []string {
	var machines []string
	if id := strings.TrimSpace(cfg.InstallationID); id != "" {
		machines = append(machines, id)
	}
	// A restored archive stores this host's new sessions under
	// reporting_machine_id rather than the installation it came from.
	if id := strings.TrimSpace(cfg.ReportingMachineID); id != "" && id != cfg.InstallationID {
		machines = append(machines, id)
	}
	if name := strings.TrimSpace(cfg.LocalMachineName); name != "" {
		machines = append(machines, name)
	}
	return machines
}

type originMetadataLookup struct {
	byID       map[string]db.RemoteOriginSessionIdentity
	byFilePath map[string]db.RemoteOriginSessionIdentity
}

func newOriginMetadataLookup(sessions []db.RemoteOriginSessionIdentity) syncpkg.OriginMetadataProvider {
	if len(sessions) == 0 {
		return nil
	}
	byID := make(map[string]db.RemoteOriginSessionIdentity, len(sessions))
	byFilePath := make(map[string]db.RemoteOriginSessionIdentity)
	ambiguousPaths := make(map[string]bool)
	for _, item := range sessions {
		if !item.HasIdentity() {
			continue
		}
		if id := strings.TrimSpace(item.SessionID); id != "" {
			byID[id] = item
		}
		if key := normalizeOriginFilePathKey(item.FilePath); key != "" && !ambiguousPaths[key] {
			if _, exists := byFilePath[key]; exists {
				delete(byFilePath, key)
				ambiguousPaths[key] = true
			} else {
				byFilePath[key] = item
			}
		}
	}
	if len(byID) == 0 && len(byFilePath) == 0 {
		return nil
	}
	return &originMetadataLookup{
		byID:       byID,
		byFilePath: byFilePath,
	}
}

func (l *originMetadataLookup) SessionIdentity(rawSessionID string) (db.RemoteOriginSessionIdentity, bool) {
	item, ok := l.byID[strings.TrimSpace(rawSessionID)]
	return item, ok
}

func (l *originMetadataLookup) SessionIdentityByFilePath(remoteFilePath string) (db.RemoteOriginSessionIdentity, bool) {
	key := normalizeOriginFilePathKey(remoteFilePath)
	if key == "" {
		return db.RemoteOriginSessionIdentity{}, false
	}
	item, ok := l.byFilePath[key]
	return item, ok
}

func normalizeOriginFilePathKey(raw string) string {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return ""
	}
	return strings.ReplaceAll(trimmed, `\`, "/")
}
