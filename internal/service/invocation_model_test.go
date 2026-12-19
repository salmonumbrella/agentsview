package service

import (
	"context"
	"os"
	"path/filepath"
	"strconv"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"go.kenn.io/agentsview/internal/config"
	"go.kenn.io/agentsview/internal/db"
	"go.kenn.io/agentsview/internal/ingest"
	"go.kenn.io/agentsview/internal/parser"
)

func TestInvocationRequestValidation(t *testing.T) {
	for _, req := range []InvocationModelRequest{{}, {Agent: "codex", SessionID: "example", At: "invalid"}} {
		_, err := (&directBackend{}).InvocationModel(t.Context(), req)
		require.ErrorIs(t, err, ErrInvalidInvocationModelRequest)
	}
	result, err := (&directBackend{}).InvocationModel(t.Context(), InvocationModelRequest{Agent: "codex", SessionID: "example", At: time.Now().Add(time.Hour).Format(time.RFC3339Nano)})
	require.NoError(t, err)
	assert.Equal(t, "clock", result.Reason)
}

func TestInvocationResolution(t *testing.T) {
	at := time.Date(2026, 1, 1, 10, 0, 1, 500000000, time.UTC)
	call := invocationCall{State: "bounded", Start: at.Add(-time.Second), End: at.Add(time.Second), Model: "model-a", Source: "turn", Direct: true, HasResults: true}
	base := func() invocationFamily {
		return invocationFamily{Members: []invocationMember{{ID: "codex:example", Agent: "codex", Version: 237, invocationTranscript: invocationTranscript{High: at.Add(time.Hour), Calls: []invocationCall{call}}}}}
	}
	for _, tt := range []struct {
		name, reason string
		change       func(*invocationFamily, *InvocationModelRequest)
	}{
		{"recorded", "", func(*invocationFamily, *InvocationModelRequest) {}},
		{"stale", "not_ingested", func(_ *invocationFamily, r *InvocationModelRequest) { r.ArchiveStale = true }},
		{"repair", "not_ingested", func(v *invocationFamily, _ *InvocationModelRequest) { v.Repair = true }},
		{"untrusted", "incomplete", func(v *invocationFamily, _ *InvocationModelRequest) { v.Members[0].Version = 236 }},
		{"orphan", "not_ingested", func(v *invocationFamily, _ *InvocationModelRequest) { v.Members[0].Calls[0].HasResults = false }},
		{"missing child", "not_ingested", func(v *invocationFamily, _ *InvocationModelRequest) { v.Members[0].Launches = []string{"child"} }},
		{"root highwater", "not_ingested", func(v *invocationFamily, _ *InvocationModelRequest) { v.Members[0].High = at }},
		{"unusable", "ambiguous", func(v *invocationFamily, _ *InvocationModelRequest) { v.Members[0].Calls[0].State = "unusable" }},
		{"empty input", "redacted", func(v *invocationFamily, _ *InvocationModelRequest) { v.Members[0].Calls[0].Empty = true }},
		{"script", "not_found", func(v *invocationFamily, _ *InvocationModelRequest) { v.Members[0].Calls[0].Direct = false }},
		{"no model", "no_model", func(v *invocationFamily, _ *InvocationModelRequest) { v.Members[0].Calls[0].Model = "" }},
		{"synthetic", "synthetic", func(v *invocationFamily, _ *InvocationModelRequest) { v.Members[0].Calls[0].Model = "<synthetic>" }},
		{"inherited", "inherited", func(v *invocationFamily, _ *InvocationModelRequest) { v.Members[0].Calls[0].Source = "session" }},
		{"two models", "ambiguous", func(v *invocationFamily, _ *InvocationModelRequest) {
			c := call
			c.Model = "model-b"
			v.Members[0].Calls = append(v.Members[0].Calls, c)
		}},
		{"parallel same model", "", func(v *invocationFamily, _ *InvocationModelRequest) {
			v.Members[0].Calls = append(v.Members[0].Calls, call)
		}},
		{"ID cannot exclude other model", "ambiguous", func(v *invocationFamily, r *InvocationModelRequest) {
			r.CallID = "call"
			c := call
			c.Model = "model-b"
			v.Members[0].Calls = append(v.Members[0].Calls, c)
		}},
		{"ID absent", "", func(_ *invocationFamily, r *InvocationModelRequest) { r.CallID = "absent" }},
		{"parallel calls with ID", "", func(v *invocationFamily, r *InvocationModelRequest) {
			r.CallID = "call"
			v.Members[0].Calls = append(v.Members[0].Calls, call)
		}},
		{"unproven mode", "ambiguous", func(v *invocationFamily, r *InvocationModelRequest) {
			r.CallID = "call"
			c := call
			c.Direct = false
			c.Model = "model-b"
			v.Members[0].Calls = append(v.Members[0].Calls, c)
		}},
		{"open other model by ID", "ambiguous", func(v *invocationFamily, r *InvocationModelRequest) {
			r.CallID = "call"
			c := call
			c.Model = "model-b"
			c.State = "open"
			c.End = time.Time{}
			c.Direct = false
			v.Members[0].Calls = append(v.Members[0].Calls, c)
		}},
		{"same model open call with ID", "", func(v *invocationFamily, r *InvocationModelRequest) {
			r.CallID = "other"
			c := call
			c.State = "open"
			c.End = time.Time{}
			c.Direct = false
			v.Members[0].Calls = append(v.Members[0].Calls, c)
		}},
		{"same model script with ID", "", func(v *invocationFamily, r *InvocationModelRequest) {
			r.CallID = "other"
			c := call
			c.Direct = false
			v.Members[0].Calls = append(v.Members[0].Calls, c)
		}},
		{"earlier process ended", "", func(v *invocationFamily, _ *InvocationModelRequest) {
			c := call
			c.Model = "model-b"
			c.End = at.Add(-invocationWindow - time.Nanosecond)
			c.Direct = false
			v.Members[0].Calls = append(v.Members[0].Calls, c)
		}},
		{"inclusive end", "ambiguous", func(v *invocationFamily, _ *InvocationModelRequest) {
			c := call
			c.Model = "model-b"
			c.End = at.Add(-invocationWindow)
			v.Members[0].Calls = append(v.Members[0].Calls, c)
		}},
		{"inclusive start", "ambiguous", func(v *invocationFamily, _ *InvocationModelRequest) {
			c := call
			c.Model = "model-b"
			c.Start = at.Add(invocationWindow)
			c.End = time.Time{}
			c.State = "open"
			v.Members[0].Calls = append(v.Members[0].Calls, c)
		}},
	} {
		t.Run(tt.name, func(t *testing.T) {
			v := base()
			r := InvocationModelRequest{Agent: "codex"}
			tt.change(&v, &r)
			got := resolveInvocationModel(r, at, v)
			assert.Equal(t, tt.reason, got.Reason)
			if tt.reason == "" {
				assert.Equal(t, "recorded", got.State)
				assert.Equal(t, "window", got.MatchedBy)
			}
		})
	}
}

type invocationTestStore struct {
	db.Store
	session      db.Session
	messages     []db.Message
	children     map[string][]db.Session
	sessions     map[string]db.Session
	transcripts  map[string][]db.Message
	loads        int
	reads        int
	mutate       bool
	ids          []string
	lookupError  error
	copiesArrive bool
	lookups      int
	raw          string
}

func (s *invocationTestStore) GetSession(_ context.Context, id string) (*db.Session, error) {
	v := s.session
	if s.sessions != nil {
		v = s.sessions[id]
	}
	if s.mutate {
		s.reads++
		end := time.Date(2026, 1, 1, 12, 0, s.reads, 0, time.UTC).Format(time.RFC3339Nano)
		v.EndedAt = &end
	}
	return &v, nil
}

func (s *invocationTestStore) GetSessionFull(context.Context, string) (*db.Session, error) {
	v := s.session
	return &v, nil
}

func (s *invocationTestStore) FindSessionIDsByRawSuffix(_ context.Context, raw string, limit int) ([]string, error) {
	if s.lookupError != nil {
		return nil, s.lookupError
	}
	s.lookups++
	s.raw = raw
	if s.copiesArrive && s.lookups > 1 {
		return []string{s.session.ID, s.session.ID}, nil
	}
	if s.ids != nil {
		return s.ids[:min(len(s.ids), limit)], nil
	}
	return []string{s.session.ID}, nil
}

func (s *invocationTestStore) GetAllMessages(_ context.Context, id string) ([]db.Message, error) {
	s.loads++
	if s.transcripts != nil {
		return s.transcripts[id], nil
	}
	return s.messages, nil
}

func (s *invocationTestStore) GetChildSessions(_ context.Context, id string) ([]db.Session, error) {
	return s.children[id], nil
}

func TestInvocationModelProviderFixtures(t *testing.T) {
	for _, agent := range []parser.AgentType{parser.AgentCodex, parser.AgentOMP} {
		t.Run(string(agent), func(t *testing.T) {
			name := "codex"
			raw := "invocation-codex"
			if agent == parser.AgentOMP {
				name = "omp"
				raw = "invocation-omp"
			}
			data, err := os.ReadFile(filepath.Join("..", "parser", "testdata", "invocation", name+".jsonl"))
			require.NoError(t, err)
			path := filepath.Join(t.TempDir(), "session.jsonl")
			require.NoError(t, os.WriteFile(path, data, 0o600))
			provider, ok := parser.NewProvider(agent, parser.ProviderConfig{Roots: []string{filepath.Dir(path)}, Machine: "fixture"})
			require.True(t, ok)
			outcome, err := provider.Parse(t.Context(), parser.ParseRequest{Source: parser.SourceRef{Provider: agent, Key: path, DisplayPath: path, ProjectHint: "example", Opaque: parser.JSONLSource{Root: filepath.Dir(path), Path: path}}})
			require.NoError(t, err)
			require.Len(t, outcome.Results, 1)
			parsed := outcome.Results[0].Result.Messages
			messages, err := ingest.ConvertMessagesContext(t.Context(), name+":"+raw, agent, parsed, nil)
			require.NoError(t, err)
			revision := "1"
			store := &invocationTestStore{session: db.Session{ID: name + ":" + raw, Agent: string(agent), DataVersion: 237, TranscriptRevision: &revision}, messages: messages}
			// Transcript high-water is positive evidence independent of a call's end.
			store.messages = append(store.messages, db.Message{Timestamp: "2026-01-01T10:00:09.100Z"})
			b := NewReadOnlyBackend(store)
			result, err := b.InvocationModel(t.Context(), InvocationModelRequest{Agent: string(agent), SessionID: raw, At: "2026-01-01T10:00:01.500Z"})
			require.NoError(t, err)
			assert.Equal(t, "recorded", result.State, "%+v", result)
			canonical, err := b.InvocationModel(t.Context(), InvocationModelRequest{Agent: string(agent), SessionID: store.session.ID, At: "2026-01-01T10:00:01.500Z", CallID: "unverified"})
			require.NoError(t, err)
			assert.Equal(t, result, canonical)
			assert.Equal(t, raw, store.raw)
			if agent == parser.AgentCodex {
				assert.Equal(t, "model-0", result.Model)
				second, err := b.InvocationModel(t.Context(), InvocationModelRequest{Agent: string(agent), SessionID: raw, At: "2026-01-01T10:00:02.500Z", CallID: "invocation-call-1"})
				require.NoError(t, err)
				assert.Equal(t, "ambiguous", second.Reason)
			} else {
				assert.Equal(t, "model-omp", result.Model)
			}
		})
	}
}

func TestInvocationEvidenceAndChildCompletion(t *testing.T) {
	at := time.Date(2026, 1, 1, 10, 0, 1, 500000000, time.UTC)
	call := invocationCall{State: "bounded", Start: at.Add(-time.Second), End: at.Add(time.Second), Model: "model-a", Source: "turn", Direct: true, HasResults: true}
	for _, tt := range []struct {
		name, reason string
		evidence     []parser.ExecutionEvidence
		child        bool
		end          string
	}{
		{name: "overlapping gap", reason: "incomplete", evidence: []parser.ExecutionEvidence{{Kind: "gap", Start: at, End: at.Add(time.Second)}}},
		{name: "unknown gap", reason: "incomplete", evidence: []parser.ExecutionEvidence{{Kind: "gap", Start: at.Add(time.Hour)}}},
		{name: "gap outside", evidence: []parser.ExecutionEvidence{{Kind: "gap", Start: at.Add(-time.Hour), End: at.Add(-time.Minute)}}},
		{name: "discarded other model", reason: "ambiguous", evidence: []parser.ExecutionEvidence{{Kind: "call", Start: at.Add(-time.Second), End: at.Add(time.Second), Mode: "shell", Model: "model-b"}}},
		{name: "discarded same model", reason: "inherited", evidence: []parser.ExecutionEvidence{{Kind: "call", Start: at.Add(-time.Second), Mode: "shell", Model: "model-a"}}},
		{name: "ended child before window", child: true, end: "2026-01-01T10:00:01.399999999Z"},
		{name: "ended child at lower bound", child: true, end: "2026-01-01T10:00:01.400Z", reason: "not_ingested"},
		{name: "ended child inside window", child: true, end: at.Format(time.RFC3339Nano), reason: "not_ingested"},
		{name: "ended child at upper bound", child: true, end: "2026-01-01T10:00:01.600Z", reason: "not_ingested"},
		{name: "unfinished child", child: true, reason: "not_ingested"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			root := invocationMember{ID: "root", Agent: "codex", Version: 237, invocationTranscript: invocationTranscript{High: at.Add(time.Hour), Calls: []invocationCall{call}}, Evidence: db.EncodeExecutionEvidence(tt.evidence)}
			view := invocationFamily{Members: []invocationMember{root}}
			if tt.child {
				view.Members = append(view.Members, invocationMember{ID: "child", Agent: "claude", Version: 237, End: tt.end, Termination: string(parser.TerminationAwaitingUser)})
			}
			assert.Equal(t, tt.reason, resolveInvocationModel(InvocationModelRequest{Agent: "codex"}, at, view).Reason)
		})
	}
}

func TestInvocationChangingEndFailsClosed(t *testing.T) {
	revision := "1"
	store := &invocationTestStore{session: db.Session{ID: "codex:example", Agent: "codex", DataVersion: 237, TranscriptRevision: &revision}, mutate: true}
	got, err := NewReadOnlyBackend(store).InvocationModel(t.Context(), InvocationModelRequest{Agent: "codex", SessionID: "example", At: "2026-01-01T10:00:01.500Z"})
	require.NoError(t, err)
	assert.Equal(t, "not_ingested", got.Reason)
}

func TestInvocationVerifiedGrandchild(t *testing.T) {
	revision := "1"
	root := db.Session{ID: "root", Agent: "claude", DataVersion: 237, TranscriptRevision: &revision}
	child := root
	child.ID = "child"
	child.RelationshipType = "subagent"
	grandchild := child
	grandchild.ID = "grandchild"
	launch := func(id string) db.Message {
		return db.Message{Timestamp: "2026-01-01T10:00:00.100Z", ToolCalls: []db.ToolCall{{ToolUseID: "launch", ToolName: "Task", Category: "Task", SubagentSessionID: id}}}
	}
	high := db.Message{Timestamp: "2026-01-01T10:00:09.100Z"}
	shell := db.Message{Timestamp: "2026-01-01T10:00:01.100Z", Model: "child-model", ModelSource: "entry", ToolCalls: []db.ToolCall{{ToolUseID: "call", ToolName: "Bash", Category: "Bash", InputJSON: `{"command":"kata list"}`, StartedAt: "2026-01-01T10:00:01.100Z", ResultEvents: []db.ToolResultEvent{{Timestamp: "2026-01-01T10:00:01.900Z", Terminal: true}}}}}
	store := &invocationTestStore{session: root, sessions: map[string]db.Session{"root": root, "child": child, "grandchild": grandchild}, children: map[string][]db.Session{"root": {child}, "child": {grandchild}}, transcripts: map[string][]db.Message{"root": {launch("child"), high}, "child": {launch("grandchild"), high}, "grandchild": {shell, high}}}
	req := InvocationModelRequest{Agent: "claude", SessionID: "root", At: "2026-01-01T10:00:01.500Z"}
	got, err := NewReadOnlyBackend(store).InvocationModel(t.Context(), req)
	require.NoError(t, err)
	assert.Equal(t, "not_ingested", got.Reason, "mirror cannot rule out pending link repairs")
	store.loads = 0
	backend := NewReadOnlyBackend(invocationRepairStore{store})
	got, err = backend.InvocationModel(t.Context(), req)
	require.NoError(t, err)
	assert.Equal(t, "child-model", got.Model)
	assert.Equal(t, 3, store.loads)
	t.Run("reused launch ID", func(t *testing.T) {
		first, second := launch("child"), launch("child")
		first.ToolCalls[0].ResultEvents = []db.ToolResultEvent{{SubagentSessionID: "child"}}
		second.ToolCalls[0].ResultEvents = []db.ToolResultEvent{{SubagentSessionID: "missing"}}
		original := store.transcripts["root"]
		defer func() { store.transcripts["root"] = original }()
		store.transcripts["root"] = []db.Message{first, second, shell, high}
		got, err := backend.InvocationModel(t.Context(), req)
		require.NoError(t, err)
		assert.Equal(t, "not_ingested", got.Reason)
	})
	t.Run("missing start on merged message", func(t *testing.T) {
		other := shell
		other.Model = "other-model"
		other.Timestamp = high.Timestamp
		other.ToolCalls = []db.ToolCall{shell.ToolCalls[0]}
		other.ToolCalls[0].ToolUseID = "other"
		other.ToolCalls[0].StartedAt = ""
		original := store.transcripts["grandchild"]
		defer func() { store.transcripts["grandchild"] = original }()
		store.transcripts["grandchild"] = []db.Message{shell, other}
		got, err := backend.InvocationModel(t.Context(), req)
		require.NoError(t, err)
		assert.Equal(t, "ambiguous", got.Reason)
	})
	moving := invocationJoiningStore{invocationRepairStore{store}}
	got, err = NewReadOnlyBackend(moving).InvocationModel(t.Context(), req)
	require.NoError(t, err)
	assert.Equal(t, "not_ingested", got.Reason, "continuation changed between family reads")
	later := launch("grandchild")
	later.ToolCalls[0].StartedAt = "2026-01-01T10:00:01.600000001Z"
	store.transcripts["child"] = []db.Message{later, high}
	got, err = backend.InvocationModel(t.Context(), req)
	require.NoError(t, err)
	assert.Equal(t, "not_found", got.Reason)
	later.ToolCalls[0].StartedAt = "2026-01-01T10:00:01.600Z"
	got, err = backend.InvocationModel(t.Context(), req)
	require.NoError(t, err)
	assert.Equal(t, "child-model", got.Model)
	store.transcripts["child"][0].Timestamp = ""
	later.ToolCalls[0].StartedAt = ""
	got, err = backend.InvocationModel(t.Context(), req)
	require.NoError(t, err)
	assert.Equal(t, "child-model", got.Model)
	store.transcripts["child"] = []db.Message{launch("grandchild"), high}
	delete(store.children, "child")
	got, err = backend.InvocationModel(t.Context(), req)
	require.NoError(t, err)
	assert.Equal(t, "not_ingested", got.Reason)
}

// A continuation replaces the child's transcript between family observations,
// while each individual checked read sees a stable revision.
type invocationJoiningStore struct{ invocationRepairStore }

func (s invocationJoiningStore) GetSession(ctx context.Context, id string) (*db.Session, error) {
	session, err := s.invocationTestStore.GetSession(ctx, id)
	if err == nil && id == "grandchild" {
		revision := strconv.Itoa(s.lookups)
		session.TranscriptRevision = &revision
	}
	return session, err
}

type invocationRedactedStore struct{ db.Store }

func (invocationRedactedStore) ArchiveContent() config.ArchiveContent {
	return config.ArchiveContentUsage
}

func TestInvocationUsageArchive(t *testing.T) {
	got, err := NewReadOnlyBackend(invocationRedactedStore{}).InvocationModel(t.Context(), InvocationModelRequest{Agent: "codex", SessionID: "example", At: "2026-01-01T10:00:01.500Z"})
	require.NoError(t, err)
	assert.Equal(t, "redacted", got.Reason)
}

func TestInvocationCandidateRules(t *testing.T) {
	revision := "1"
	for _, tt := range []struct {
		name, reason string
		ids          []string
		err          error
		arrive       bool
	}{
		{name: "missing", reason: "session_not_found", ids: []string{}},
		{name: "wrong native suffix", reason: "session_not_found", ids: []string{"codex:another-example"}},
		{name: "two copies", reason: "session_ambiguous", ids: []string{"codex:example", "host~codex:example"}},
		{name: "trashed", reason: "session_not_found", err: db.ErrSessionTrashed},
		{name: "copy arrives", reason: "not_ingested", arrive: true},
	} {
		t.Run(tt.name, func(t *testing.T) {
			session := db.Session{ID: "codex:example", Agent: "codex", DataVersion: 237, TranscriptRevision: &revision}
			store := &invocationTestStore{session: session, ids: tt.ids, lookupError: tt.err, copiesArrive: tt.arrive, messages: []db.Message{{Timestamp: "2026-01-01T10:00:09.100Z"}}}
			if tt.name == "wrong native suffix" {
				store.session.ID = tt.ids[0]
			}
			got, err := NewReadOnlyBackend(store).InvocationModel(t.Context(), InvocationModelRequest{Agent: "codex", SessionID: "example", At: "2026-01-01T10:00:01.500Z"})
			require.NoError(t, err)
			assert.Equal(t, tt.reason, got.Reason)
		})
	}
}

func TestInvocationComparesInstants(t *testing.T) {
	revision := "1"
	makeCall := func(id, model, start, end, command string) db.Message {
		return db.Message{Timestamp: start, Model: model, ModelSource: "turn", ToolCalls: []db.ToolCall{{ToolUseID: id, ToolName: "exec_command", Category: "Bash", StartedAt: start, InputJSON: command, ResultEvents: []db.ToolResultEvent{{Terminal: true, Timestamp: end}}}}}
	}
	// The second call sorts after the write as text, but overlaps as an instant.
	store := &invocationTestStore{session: db.Session{ID: "codex:example", Agent: "codex", DataVersion: 237, TranscriptRevision: &revision}, messages: []db.Message{
		makeCall("kata", "model-a", "2026-01-01T10:00:01.100Z", "2026-01-01T10:00:01.900Z", `{"cmd":"kata list"}`),
		makeCall("script", "model-b", "2026-01-01T11:00:00.100+01:00", "2026-01-01T11:00:02.900+01:00", `{"cmd":"./run.sh"}`),
		{Timestamp: "2026-01-01T10:00:09.100Z"},
	}}
	got, err := NewReadOnlyBackend(store).InvocationModel(t.Context(), InvocationModelRequest{Agent: "codex", SessionID: "example", At: "2026-01-01T10:00:01.500Z"})
	require.NoError(t, err)
	assert.Equal(t, "ambiguous", got.Reason)
}

type invocationRepairStore struct{ *invocationTestStore }

func (invocationRepairStore) SubagentRepairPendingFor(_ context.Context, ids []string) (bool, error) {
	return len(ids) == 1 && (ids[0] == "root" || ids[0] == "codex:example"), nil
}

func TestInvocationReadOnlyWrapperChecksRepair(t *testing.T) {
	revision := "1"
	store := invocationRepairStore{&invocationTestStore{session: db.Session{ID: "codex:example", Agent: "codex", DataVersion: 237, TranscriptRevision: &revision}, messages: []db.Message{{Timestamp: "2026-01-01T10:00:09.100Z"}}}}
	got, err := NewReadOnlyBackend(store).InvocationModel(t.Context(), InvocationModelRequest{Agent: "codex", SessionID: "example", At: "2026-01-01T10:00:01.500Z"})
	require.NoError(t, err)
	assert.Equal(t, "not_found", got.Reason)
	store.session.ID = "root"
	store.session.Agent = "claude"
	got, err = NewReadOnlyBackend(store).InvocationModel(t.Context(), InvocationModelRequest{Agent: "claude", SessionID: "root", At: "2026-01-01T10:00:01.500Z"})
	require.NoError(t, err)
	assert.Equal(t, "not_ingested", got.Reason)
}

func TestInvocationFamilyIsClaudeSpecific(t *testing.T) {
	revision := "1"
	root := db.Session{ID: "codex:example", Agent: "codex", DataVersion: 237, TranscriptRevision: &revision}
	child := root
	child.ID = "codex:child"
	child.RelationshipType = "subagent"
	high := db.Message{Timestamp: "2026-01-01T10:00:09.100Z"}
	launch := db.Message{Timestamp: "2026-01-01T10:00:00.100Z", ToolCalls: []db.ToolCall{{Category: "Task", SubagentSessionID: child.ID}}}
	shell := db.Message{Timestamp: "2026-01-01T10:00:01.100Z", Model: "child-model", ModelSource: "turn", ToolCalls: []db.ToolCall{{ToolName: "exec_command", Category: "Bash", ToolUseID: "child-call", StartedAt: "2026-01-01T10:00:01.100Z", InputJSON: `{"cmd":"kata list"}`, ResultEvents: []db.ToolResultEvent{{Timestamp: "2026-01-01T10:00:01.900Z", Terminal: true}}}}}
	store := &invocationTestStore{session: root, sessions: map[string]db.Session{root.ID: root, child.ID: child}, children: map[string][]db.Session{root.ID: {child}}, transcripts: map[string][]db.Message{root.ID: {launch, high}, child.ID: {shell, high}}}
	got, err := NewReadOnlyBackend(store).InvocationModel(t.Context(), InvocationModelRequest{Agent: "codex", SessionID: "example", At: "2026-01-01T10:00:01.500Z"})
	require.NoError(t, err)
	assert.Equal(t, "not_found", got.Reason)
}

type invocationMovingStore struct{ *invocationTestStore }

func (s invocationMovingStore) SessionSourceBinding(context.Context, string) (string, error) {
	// Each individual checked read is stable, but each family pass resolves
	// the same public ID and transcript revision to a different source.
	if s.lookups%2 == 0 {
		return "second", nil
	}
	return "first", nil
}

func (invocationMovingStore) SessionSourceChanged(error) bool { return false }

func TestInvocationChangingSourceFailsClosed(t *testing.T) {
	revision := "1"
	store := invocationMovingStore{&invocationTestStore{
		session:  db.Session{ID: "codex:example", Agent: "codex", DataVersion: 237, TranscriptRevision: &revision},
		messages: []db.Message{{Timestamp: "2026-01-01T10:00:09.100Z"}},
	}}
	got, err := NewReadOnlyBackend(store).InvocationModel(t.Context(), InvocationModelRequest{Agent: "codex", SessionID: "example", At: "2026-01-01T10:00:01.500Z"})
	require.NoError(t, err)
	assert.Equal(t, "not_ingested", got.Reason)
}

func TestInvocationFiltersHarnessBeforeAmbiguity(t *testing.T) {
	revision := "1"
	root := db.Session{ID: "codex:example", Agent: "codex", DataVersion: 237, TranscriptRevision: &revision}
	store := &invocationTestStore{session: root, sessions: map[string]db.Session{root.ID: root}, messages: []db.Message{{Timestamp: "2026-01-01T10:00:09.100Z"}}}
	for _, agent := range []string{"pi", "omp", "gemini", "cursor", "opencode", "amp", "copilot", "cline"} {
		id := agent + ":example"
		store.ids = append(store.ids, id)
		store.sessions[id] = db.Session{ID: id, Agent: agent}
	}
	req := InvocationModelRequest{Agent: "codex", SessionID: "example", At: "2026-01-01T10:00:01.500Z"}
	check := func(want string) {
		t.Helper()
		got, err := NewReadOnlyBackend(store).InvocationModel(t.Context(), req)
		require.NoError(t, err)
		assert.Equal(t, want, got.Reason)
	}
	check("session_not_found")
	store.ids = append(store.ids, root.ID)
	check("not_found")
	root.ID = "host~codex:example"
	store.sessions[root.ID] = root
	store.ids = append(store.ids, root.ID)
	check("session_ambiguous")
}
