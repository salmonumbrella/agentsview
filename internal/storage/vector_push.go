package storage

import (
	"context"
	"errors"
	"fmt"
	"strings"

	"go.kenn.io/agentsview/internal/db"
)

// VectorGenerationInfo identifies the local embedding generation being pushed.
// Machines whose embedding config produces the same Fingerprint share one
// replica generation (and one chunk table); Model and Dimension are recorded
// for diagnostics and to size the vector column.
type VectorGenerationInfo struct {
	Fingerprint    string
	Model          string
	Dimension      int
	CorpusRevision string // completed Recall index revision, empty until built
	// Params is the generation's immutable input recipe; nil when the
	// generation is unpublished or predates recipe publication.
	Params map[string]string
}

func (g VectorGenerationInfo) IsRecall() bool {
	return g.Params["doc_unit_scheme"] == "recall_entry_v2"
}

// RecallGenerationAmbiguity describes incompatible extraction corpora sharing a recipe.
func RecallGenerationAmbiguity(gens []VectorGenerationInfo) string {
	parts := make([]string, 0, len(gens))
	for _, g := range gens {
		parts = append(parts, fmt.Sprintf("model %q, generation fingerprint %q, corpus fingerprint %q", g.Model, g.Fingerprint, g.Params["corpus_fingerprint"]))
	}
	return "ambiguous Recall generations: " + strings.Join(parts, "; ") + "; align extraction settings and repush, or remove obsolete generations with 'agentsview replica pg vectors drop <id>'"
}

// VectorPushChunk is one embedded slice of a document. ChunkIndex is stable
// within a doc_key so re-pushes overwrite the same (doc_key, chunk_index) row.
type VectorPushChunk struct {
	ChunkIndex int
	Embedding  []float32
}

// VectorPushDoc mirrors one local vectors.db document row plus its embeddings.
// DocKey is globally unique and shared across generations, which is why a
// replica keeps one backend-agnostic vector_documents table upserted by
// doc_key rather than a per-generation table.
type VectorPushDoc struct {
	DocKey      string
	SessionID   string
	SourceUUID  string
	Ordinal     int
	OrdinalEnd  int
	Subordinate bool
	OffsetsJSON string
	Content     string
	ContentHash string
	Chunks      []VectorPushChunk
}

// VectorPushSource supplies one transaction-owned local export for a replica
// push phase. The export keeps generation metadata, aggregate hashes, and
// document and chunk reads on one SQLite snapshot.
type VectorPushSource interface {
	BeginExport(ctx context.Context, sessionIDs []string) (VectorExport, bool, error)
}

// RecallVectorPushSource is optional on a message source. A nil export with
// a generation identifies an incomplete build that must block hub queries.
type RecallVectorPushSource interface {
	BeginRecallExport(ctx context.Context, database *db.DB) (VectorExport, VectorGenerationInfo, error)
}

// VectorExportPreparer is an optional VectorPushSource hook for sources that
// build embeddings on demand. Once per vector phase, a replica confirms it can
// store vectors, registers PlannedGeneration when ok is true, and only then
// calls PrepareExport and BeginExport. A replica that cannot store or register
// the generation skips the phase without a build.
type VectorExportPreparer interface {
	PlannedGeneration(ctx context.Context) (gen VectorGenerationInfo, ok bool, err error)
	PrepareExport(ctx context.Context) error
}

// VectorExport is one open read of the local vector index.
type VectorExport interface {
	Generation() VectorGenerationInfo
	SessionDocHashes(
		ctx context.Context, sessionIDs []string,
	) (map[string]string, error)
	SessionDocs(
		ctx context.Context, sessionID string,
	) ([]VectorPushDoc, string, error)
	Close() error
}

// ErrVectorSourceNotReady marks a Generation error meaning the local vector
// index exists but is not safe to export right now: an embeddings build is
// rewriting it (or one was interrupted), so its session coverage is partial. A
// push that ran anyway would read that partial view as truth and evict or
// overwrite valid replica vectors. The push turns this into a clean phase
// skip; the next push after the build completes sends everything that
// changed.
var ErrVectorSourceNotReady = errors.New(
	"local vector index is not fully embedded (build in progress or interrupted)")
