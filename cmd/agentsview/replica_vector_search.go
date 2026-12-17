package main

import (
	"context"
	"fmt"
	"log"
	"strings"

	kitvec "go.kenn.io/kit/vector"

	"go.kenn.io/agentsview/internal/config"
	"go.kenn.io/agentsview/internal/db"
	"go.kenn.io/agentsview/internal/postgres"
	"go.kenn.io/agentsview/internal/storage"
)

// replicaVectorUnavailableReason explains why the replica could not serve the
// local embeddings config: unavailable is the backend's own description of
// the miss (no matching generation, or one that is not fully written) and
// present lists the generations the replica does have, so an operator can
// tell a "wrong config" miss from a "never pushed" one.
func replicaVectorUnavailableReason(
	backend storage.Replica, unavailable string, present []storage.VectorGenerationInfo,
) string {
	fps := make([]string, 0, len(present))
	for _, g := range present {
		fps = append(fps, g.Fingerprint)
	}
	return fmt.Sprintf(
		"semantic search: %s (present: %s); run 'agentsview replica %s push' from a "+
			"machine with a matching [vector.embeddings] config",
		unavailable, strings.Join(fps, ", "), backend.Name())
}

// wireReplicaVectorSearch attaches semantic search to store when the local
// [vector.embeddings] config's fingerprint matches a generation already
// pushed to the replica. It is the shared startup gate for every replica
// read surface: `<backend> serve` (which treats the returned error as fatal)
// and the CLI direct-read path via wireReplicaReadVectorSearch (which warns
// and degrades). label prefixes the log lines with the calling surface.
//
// A miss is never an error: a replica that cannot serve vectors, a
// fingerprint mismatch, or a generation that is not fully written each leave
// semantic search unavailable (a recorded reason surfaced through
// db.ErrSemanticUnavailable) rather than failing construction. It returns an
// error only for a genuinely unexpected query failure or an embeddings
// config the query encoder cannot be built from; the caller decides whether
// that is fatal.
//
// Message search needs no per-query staleness gate: a pushed generation is keyed by its
// immutable fingerprint, so a startup match cannot go stale while the process
// runs. Changing the local embeddings config changes the fingerprint, which
// requires restarting the serve (or re-running the CLI command), and that
// restart re-runs this gate.
func wireReplicaVectorSearch(
	ctx context.Context, appCfg config.Config, backend storage.Replica,
	store storage.ReplicaStore, label string, warmer *queryWarmer,
) error {
	vectorStore, ok := store.(storage.VectorSearchStore)
	if !ok {
		return nil
	}
	recallStore, _ := store.(storage.RecallVectorSearchStore)
	setUnavailable := func(reason string) {
		vectorStore.SetSemanticUnavailableReason(reason)
		if recallStore != nil {
			recallStore.SetRecallSemanticUnavailableReason(reason)
		}
	}
	_, hosted := store.(*postgres.HostedStore)
	hostedHint := "configure [vector] and [vector.embeddings] for the hosted target, then run 'agentsview replica pg hosted-provision provision' with the owner target"
	provider, ok := backend.(storage.VectorSearchProvider)
	if !ok {
		setUnavailable(fmt.Sprintf(
			"semantic search is not supported by the %s backend", backend.DisplayName()))
		return nil
	}
	if appCfg.ArchiveContent.UsageOnly() {
		setUnavailable(
			"vector search is unavailable for usage-only archives")
		return nil
	}
	if !appCfg.Vector.Enabled && appCfg.DeploymentEmbeddings != nil {
		adopted, err := adoptReplicaVectorConfig(ctx, appCfg, backend, store)
		if err != nil {
			reason := err.Error()
			if hosted {
				reason, _, _ = strings.Cut(reason, ";")
				reason += "; " + hostedHint
			}
			setUnavailable(reason)
			log.Printf("%s: %s", label, reason)
			return nil
		}
		appCfg = adopted
	}
	if !appCfg.Vector.Enabled {
		if hosted {
			setUnavailable("semantic search: " + hostedHint)
			return nil
		}
		setUnavailable(fmt.Sprintf(
			"semantic search: %s requires [vector] enabled with a matching "+
				"[vector.embeddings] config and a generation pushed by "+
				"'agentsview replica %s push'", backend.DisplayName(), backend.Name()))
		return nil
	}
	gen := vectorGeneration(appCfg.Vector.Embeddings)
	enc, err := newVectorQueryEncoder(appCfg.Vector.Embeddings, "")
	if err != nil {
		return fmt.Errorf("building query encoder: %w", err)
	}
	encode := enc.Encode
	encodeQuery := func(ctx context.Context, text string) ([]float32, error) {
		return kitvec.EncodeOne(ctx, encode, text)
	}
	if recallProvider, ok := backend.(storage.RecallVectorSearchProvider); ok && recallStore != nil {
		gens, err := provider.VectorGenerations(ctx, store)
		if err == nil {
			err = wireReplicaRecallVectorSearch(ctx, appCfg.Vector, store, recallStore, recallProvider, gens, encodeQuery)
		}
		if err != nil {
			log.Printf("%s: wiring Recall semantic search: %v", label, err)
			recallStore.SetRecallSemanticUnavailableReason("could not open the Recall index on this hub")
		}
	}
	info := storage.VectorGenerationInfo{Fingerprint: gen.Fingerprint(), Model: gen.Model}
	searcher, unavailable, err := provider.OpenVectorSearcher(
		ctx, store, info, appCfg.Vector.Embeddings.MaxInputChars, encodeQuery)
	if err != nil {
		return err
	}
	if searcher == nil {
		present, err := provider.VectorGenerations(ctx, store)
		if err != nil {
			log.Printf("%s: listing vector generations: %v", label, err)
		}
		reason := replicaVectorUnavailableReason(backend, unavailable, present)
		if hosted {
			unavailable = strings.TrimSuffix(unavailable, " (interrupted push?)")
			reason = "semantic search: " + unavailable + "; " + hostedHint
		}
		vectorStore.SetSemanticUnavailableReason(reason)
		log.Printf("%s: %s", label, reason)
		return nil
	}
	if warmer != nil {
		encode = warmer.wrap(enc, appCfg.Vector.Embeddings)
	}
	vectorStore.SetVectorSearcher(searcher)
	log.Printf("%s: semantic search enabled (fingerprint %s, model %s)",
		label, info.Fingerprint, gen.Model)
	return nil
}

func wireReplicaRecallVectorSearch(ctx context.Context, cfg config.VectorConfig, store storage.ReplicaStore,
	recallStore storage.RecallVectorSearchStore, provider storage.RecallVectorSearchProvider,
	gens []storage.VectorGenerationInfo, encode storage.VectorQueryEncoder) error {
	var matches []storage.VectorGenerationInfo
	var present []string
	want := vectorGeneration(cfg.Embeddings).Fingerprint()
	for _, g := range gens {
		if !g.IsRecall() {
			continue
		}
		present = append(present, g.Fingerprint)
		if recipe, ok := decodeReplicaRecipe(g); ok && vectorGeneration(recipe).Fingerprint() == want {
			matches = append(matches, g)
		}
	}
	switch len(matches) {
	case 0:
		reason := "no matching Recall generation, push a built Recall index from a workstation and restart pg serve"
		if len(present) > 0 {
			reason += " (present: " + strings.Join(present, ", ") + ")"
		}
		recallStore.SetRecallSemanticUnavailableReason(reason)
	case 1:
		searcher, reason, err := provider.OpenRecallVectorSearcher(ctx, store, matches[0], cfg.RecallMaxRevisionLag, encode)
		if err != nil {
			return err
		}
		recallStore.SetRecallSemanticUnavailableReason(reason)
		recallStore.SetRecallVectorSearcher(searcher)
	default:
		recallStore.SetRecallSemanticUnavailableReason(fmt.Sprintf("%d compatible Recall generations, remove obsolete ones with 'agentsview replica pg vectors drop <id>'", len(matches)))
	}
	return nil
}

// wireReplicaReadVectorSearchFn is the direct-read service constructors' seam
// for the vector wiring call, overridable in tests that inject fake stores.
var wireReplicaReadVectorSearchFn = wireReplicaReadVectorSearch

// wireReplicaReadVectorSearch runs the shared replica vector gate for the CLI
// direct-read path (`session search --pg --semantic|--hybrid`, `mcp --pg`).
// It mirrors installDirectVectorSearcher's error semantics on the SQLite
// direct path: wiring failures never fail service construction, because
// every direct-read command shares this constructor and a vector-side
// failure must not break unrelated reads. A genuine query failure is logged
// as a warning and the command continues with semantic search returning
// db.ErrSemanticUnavailable. Stores that are not replica stores (test fakes
// injected through the store opener) are left untouched.
// blockHostedReplicaRead keeps the hosted switch, which retires workstation
// derivation, from giving a direct read an encoder. Replica servers own their
// own encoding and never pass through here.
func blockHostedReplicaRead(cfg config.Config, store storage.ReplicaStore) bool {
	vectorStore, ok := store.(storage.VectorSearchStore)
	if !ok || !cfg.HostedRawMode() {
		return false
	}
	vectorStore.SetSemanticUnavailableReason(config.ErrHostedRawMode.Error())
	return true
}

func wireReplicaReadVectorSearch(
	ctx context.Context, cfg config.Config, backend storage.Replica, store db.Store, warmer *queryWarmer,
) {
	replicaStore, ok := store.(storage.ReplicaStore)
	if !ok || blockHostedReplicaRead(cfg, replicaStore) {
		return
	}
	if err := wireReplicaVectorSearch(
		ctx, cfg, backend, replicaStore, backend.Name()+" read", warmer,
	); err != nil {
		log.Printf(
			"warning: wiring %s semantic search: %v; continuing without semantic search",
			backend.DisplayName(), err,
		)
	}
}
