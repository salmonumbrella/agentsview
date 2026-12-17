package service

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"go.kenn.io/agentsview/internal/config"
	"go.kenn.io/agentsview/internal/db"
	"go.kenn.io/agentsview/internal/integrations/docbank"
)

const fileReferenceLimit = 50

var (
	ErrInvalidFileDigest       = errors.New("sha256 must be a 64-character hexadecimal digest")
	ErrFileDigestUnsupported   = errors.New("file digest lookup requires a local image occurrence index")
	ErrSessionNotFound         = errors.New("session not found")
	ErrRawLookupUnsupported    = errors.New("server does not acknowledge raw session ID lookup")
	ErrRawLookupAmbiguousEmpty = errors.New("server cannot distinguish an empty raw lookup from a trashed session")
)

type FileReferenceOccurrence struct {
	db.FileReferencePosition
	MediaType  string          `json:"media_type"`
	Size       *int64          `json:"size"`
	State      string          `json:"state" enum:"found,not_found,unavailable,limit_exceeded,bytes_not_kept"`
	Matches    []docbank.Match `json:"matches"`
	MatchTotal int             `json:"match_total"`
}

type FileReferencesResult struct {
	TranscriptRevision string                    `json:"transcript_revision"`
	Integration        string                    `json:"integration" enum:"disabled,enabled"`
	LookupFailed       bool                      `json:"lookup_failed,omitempty" doc:"At least one Docbank lookup failed; retry may resolve unavailable occurrences."`
	Occurrences        []FileReferenceOccurrence `json:"occurrences"`
}

type FileReferencesProvider interface {
	FileReferences(context.Context, string) (FileReferencesResult, error)
}

func FileReferences(ctx context.Context, svc SessionService, id string) (FileReferencesResult, error) {
	if provider, ok := svc.(FileReferencesProvider); ok {
		return provider.FileReferences(ctx, id)
	}
	return FileReferencesResult{Integration: "disabled", Occurrences: []FileReferenceOccurrence{}}, nil
}

// SupportsFileReferences reports whether svc can look up session files, letting a backend that knows its Docbank configuration opt out.
func SupportsFileReferences(svc SessionService) bool {
	_, provider := svc.(FileReferencesProvider)
	capability, ok := svc.(interface{ SupportsFileReferences() bool })
	return provider && (!ok || capability.SupportsFileReferences())
}

func (b *directBackend) SupportsFileReferences() bool { return b.docbank != nil }

func WithDocbank(client *docbank.Client) DirectBackendOption {
	return func(b *directBackend) {
		b.docbank = client
		b.imageOccurrences = client != nil
	}
}

// WithConfiguredDocbank configures forward lookup and the local image index.
// Image text can maintain the index even without a Docbank client.
// Invalid settings leave lookup off, so no caller can send the API key to an
// endpoint that validation rejects. Config loading reports the error.
func WithConfiguredDocbank(cfg config.Config) DirectBackendOption {
	var client *docbank.Client
	if cfg.Integrations.Docbank.Enabled() {
		client = docbank.New(cfg.Integrations.Docbank)
	}
	enabled := cfg.ImageOccurrencesEnabled()
	return func(b *directBackend) {
		b.docbank = client
		b.imageOccurrences = enabled
	}
}

func (b *directBackend) FileReferences(ctx context.Context, id string) (FileReferencesResult, error) {
	out := FileReferencesResult{Integration: "disabled", Occurrences: []FileReferenceOccurrence{}}
	if b.docbank == nil {
		return out, nil
	}
	readCtx, cancelRead := context.WithTimeout(ctx, 5*time.Second)
	defer cancelRead()
	messages, revision, err := b.fileReferenceMessages(readCtx, id)
	cancelRead()
	if err != nil {
		return out, err
	}
	out.TranscriptRevision = revision
	out.Integration = "enabled"
	out.Occurrences = retainedFileOccurrences(messages)
	ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	// Each worker owns a distinct result slot; occurrences are updated after joining.
	// After one lookup fails, workers stop starting new ones: the rest would
	// most likely fail the same way, and the user can retry.
	digests := []string{}
	seen := make(map[string]int)
	for _, occurrence := range out.Occurrences {
		if _, exists := seen[occurrence.SHA256]; !exists && occurrence.SHA256 != "" && len(digests) < fileReferenceLimit {
			seen[occurrence.SHA256] = len(digests)
			digests = append(digests, occurrence.SHA256)
		}
	}
	results := make([]docbank.Result, len(digests))
	resolved := make([]bool, len(digests))
	var workers sync.WaitGroup
	var failed atomic.Bool
	for worker := range min(4, len(digests)) {
		workers.Go(func() {
			for i := worker; i < len(digests); i += 4 {
				if ctx.Err() != nil || failed.Load() {
					return
				}
				result, err := b.docbank.Lookup(ctx, digests[i])
				if err != nil {
					failed.Store(true)
					continue
				}
				results[i], resolved[i] = result, true
			}
		})
	}
	workers.Wait()
	for i := range out.Occurrences {
		occurrence := &out.Occurrences[i]
		index, exists := seen[occurrence.SHA256]
		if !exists {
			occurrence.State = unlookedState(occurrence.SHA256)
			continue
		}
		if !resolved[index] {
			out.LookupFailed = true
			continue
		}
		result := results[index]
		occurrence.State = "not_found"
		if result.Total > 0 {
			occurrence.State = "found"
		}
		occurrence.Matches, occurrence.MatchTotal = result.Matches, result.Total
	}
	return out, nil
}

// unlookedState explains an occurrence that got no Docbank lookup: dropped images
// kept no bytes to hash, and the rest exceeded the per-request lookup limit.
func unlookedState(digest string) string {
	if digest == "" {
		return "bytes_not_kept"
	}
	return "limit_exceeded"
}

// fileReferenceMessages checks the revision after all messages and their tool results
// have loaded, retrying once when a sync changes the transcript during hydration.
func (b *directBackend) fileReferenceMessages(ctx context.Context, id string) ([]db.Message, string, error) {
	var messages []db.Message
	session, err := db.ReadSessionChecked(ctx, b.db, id, func(*db.Session) error {
		var err error
		messages, err = b.db.GetAllMessages(ctx, id)
		return err
	})
	if errors.Is(err, db.ErrSessionChanged) {
		err = ErrSourceChanged
	} else if errors.Is(err, db.ErrSessionRevisionUnavailable) {
		err = ErrRevisionBoundReadUnavailable
	}
	if err != nil {
		return nil, "", err
	}
	if session == nil {
		return nil, "", ErrSessionNotFound
	}
	return messages, *session.TranscriptRevision, nil
}

func retainedFileOccurrences(messages []db.Message) []FileReferenceOccurrence {
	occurrences := []FileReferenceOccurrence{}
	add := func(ordinal int, toolID, toolName *string, event, callIndex *int, images []db.RetainedImage) {
		for _, image := range images {
			occurrences = append(occurrences, FileReferenceOccurrence{
				MessageOrdinal: ordinal, ToolUseID: toolID, ToolName: toolName,
				EventIndex: event, CallIndex: callIndex, ImageIndex: image.Index, SHA256: image.SHA256,
				MediaType: image.MediaType, Size: image.Size, State: "unavailable", Matches: []docbank.Match{},
			})
		}
	}
	for _, message := range messages {
		add(message.Ordinal, nil, nil, nil, nil, db.MarkdownAssetImages(message.Content))
		for _, call := range message.ToolCalls {
			add(message.Ordinal, new(call.ToolUseID), new(call.ToolName), nil, new(call.CallIndex), db.RetainedToolResultImages(call.ResultContent))
			for _, event := range call.ResultEvents {
				add(message.Ordinal, new(call.ToolUseID), new(call.ToolName), new(event.EventIndex), new(call.CallIndex), db.RetainedToolResultImages(event.Content))
			}
		}
	}
	return occurrences
}

type fileDigestProvider interface {
	SupportsFileDigestLookup() bool
	FileReferencesByDigest(context.Context, string, int, int) (db.FileDigestResult, error)
}

func SupportsFileDigestLookup(svc SessionService) bool {
	provider, ok := svc.(fileDigestProvider)
	return ok && provider.SupportsFileDigestLookup()
}

func FileReferencesByDigest(ctx context.Context, svc SessionService, digest string, offset, limit int) (db.FileDigestResult, error) {
	provider, ok := svc.(fileDigestProvider)
	if !ok {
		return db.FileDigestResult{}, ErrFileDigestUnsupported
	}
	if len(digest) != sha256.Size*2 {
		return db.FileDigestResult{}, ErrInvalidFileDigest
	}
	if _, err := hex.DecodeString(digest); err != nil {
		return db.FileDigestResult{}, ErrInvalidFileDigest
	}
	if offset < 0 || limit < 0 {
		return db.FileDigestResult{}, errors.New("offset and limit must be non-negative")
	}
	if limit == 0 || limit > fileReferenceLimit {
		limit = fileReferenceLimit
	}
	return provider.FileReferencesByDigest(ctx, strings.ToLower(digest), offset, limit)
}

func (b *directBackend) SupportsFileDigestLookup() bool {
	if b.local == nil || !b.imageOccurrences || b.local.ArchiveContent().OmitsToolContent() {
		return false
	}
	ready, err := b.local.ImageTextOccurrencesReady(context.Background())
	return err == nil && ready
}

func (b *directBackend) FileReferencesByDigest(ctx context.Context, digest string, offset, limit int) (db.FileDigestResult, error) {
	if b.local == nil || !b.imageOccurrences || b.local.ArchiveContent().OmitsToolContent() {
		return db.FileDigestResult{}, ErrFileDigestUnsupported
	}
	ready, err := b.local.ImageTextOccurrencesReady(ctx)
	if err != nil {
		return db.FileDigestResult{}, err
	}
	if !ready {
		return db.FileDigestResult{}, ErrFileDigestUnsupported
	}
	return b.local.FileReferencesByDigest(ctx, digest, offset, limit)
}
