package service

import (
	"context"
	"errors"
	"reflect"
	"slices"
	"sort"
	"strings"
	"time"

	"go.kenn.io/agentsview/internal/config"
	"go.kenn.io/agentsview/internal/db"
	"go.kenn.io/agentsview/internal/parser"
)

// InvocationModelAPIVersion is the first API with invocation model lookup.
const (
	InvocationModelAPIVersion = 80
	invocationWindow          = 100 * time.Millisecond
	invocationClockSkew       = 5 * time.Second
)

const (
	// InvocationReasonArchiveMismatch is final for a lookup bound to another archive or caller.
	InvocationReasonArchiveMismatch  = "archive_mismatch"
	invocationReasonRedacted         = "redacted"
	invocationReasonSessionNotFound  = "session_not_found"
	invocationReasonSessionAmbiguous = "session_ambiguous"
	invocationReasonNotIngested      = "not_ingested"
	invocationReasonIncomplete       = "incomplete"
	invocationReasonAmbiguous        = "ambiguous"
	invocationReasonNotFound         = "not_found"
	invocationReasonNoModel          = "no_model"
	invocationReasonSynthetic        = "synthetic"
	invocationReasonInherited        = "inherited"
	invocationReasonClock            = "clock"
)

// ErrInvalidInvocationModelRequest carries no caller-supplied values.
var ErrInvalidInvocationModelRequest = errors.New("invalid invocation model request")

// InvocationModelRequest identifies a write without requesting transcript content.
type InvocationModelRequest struct {
	Agent        string `json:"agent"`
	SessionID    string `json:"session_id"`
	At           string `json:"at"`
	CallID       string `json:"call_id,omitempty"`
	ArchiveStale bool   `json:"-"`
	// ExpectedIdentity binds a queued lookup. HTTP carries the pair as two top-level fields.
	ExpectedIdentity *InvocationIdentity `json:"-"`
}

// InvocationModelResult contains model metadata or a fixed unavailable reason.
type InvocationModelResult struct {
	State     string `json:"state,omitempty"`
	Agent     string `json:"agent,omitempty"`
	Model     string `json:"model,omitempty"`
	MatchedBy string `json:"matched_by,omitempty"`
	Reason    string `json:"reason,omitempty"`
}

type invocationCall struct {
	State, Model, Source      string
	Start, End                time.Time
	Direct, Empty, HasResults bool
}
type invocationTranscript struct {
	High         time.Time
	Calls        []invocationCall
	Launches     []string
	ReusedLaunch bool
}
type invocationMember struct {
	ID, Agent, Revision, Binding, End, Termination, Evidence string
	Version                                                  int
	invocationTranscript
	Children []string
}
type invocationFamily struct {
	Candidates []string
	Members    []invocationMember
	Repair     bool
}

func invocationUnavailable(reason string) *InvocationModelResult {
	return &InvocationModelResult{State: "unavailable", Reason: reason}
}

func invocationTime(value string) time.Time { t, _ := time.Parse(time.RFC3339Nano, value); return t }

func invocationString(value *string) string {
	if value == nil {
		return ""
	}
	return *value
}

func (b *directBackend) InvocationModel(ctx context.Context, req InvocationModelRequest) (*InvocationModelResult, error) {
	at, err := time.Parse(time.RFC3339Nano, req.At)
	if err != nil || req.Agent == "" || req.SessionID == "" || len(req.Agent) > 64 || len(req.SessionID) > 512 || len(req.CallID) > 512 || len(req.At) > 64 {
		return nil, ErrInvalidInvocationModelRequest
	}
	if expected := req.ExpectedIdentity; expected != nil {
		if expected.ArchiveID == "" || expected.Principal == "" {
			return nil, ErrInvalidInvocationModelRequest
		}
		actual, err := b.InvocationIdentity(ctx)
		if err != nil {
			return nil, err
		}
		if *expected != *actual {
			return invocationUnavailable(InvocationReasonArchiveMismatch), nil
		}
	}
	if at.After(time.Now().Add(invocationClockSkew)) {
		return invocationUnavailable(invocationReasonClock), nil
	}
	if archive, ok := b.db.(interface{ ArchiveContent() config.ArchiveContent }); ok && archive.ArchiveContent().OmitsToolContent() {
		return invocationUnavailable(invocationReasonRedacted), nil
	}
	def, ok := parser.AgentByType(parser.AgentType(req.Agent))
	if !ok {
		return invocationUnavailable(invocationReasonSessionNotFound), nil
	}
	for range 2 {
		a, reason, err := b.invocationFamily(ctx, def, req.SessionID, at, nil)
		if err != nil {
			return nil, err
		}
		if reason != "" {
			return invocationUnavailable(reason), nil
		}
		z, reason, err := b.invocationFamily(ctx, def, req.SessionID, at, a.Members)
		if err != nil {
			return nil, err
		}
		if reason != "" {
			return invocationUnavailable(invocationReasonNotIngested), nil
		}
		if reflect.DeepEqual(a, z) {
			return resolveInvocationModel(req, at, a), nil
		}
	}
	return invocationUnavailable(invocationReasonNotIngested), nil
}

func (b *directBackend) invocationBase(ctx context.Context, id string) (string, error) {
	if aliases, ok := b.db.(interface {
		InvocationSessionBase(context.Context, string) (string, error)
	}); ok && strings.Contains(id, "~") {
		return aliases.InvocationSessionBase(ctx, id)
	}
	return id, nil
}

func (b *directBackend) invocationFamily(ctx context.Context, def parser.AgentDef, id string, at time.Time, prior []invocationMember) (invocationFamily, string, error) {
	view := invocationFamily{}
	base, err := b.invocationBase(ctx, id)
	raw := parser.ProviderNormalizeRawSessionID(def, base)
	var ids []string
	if err == nil && raw != "" {
		ids, err = b.rawSuffixIDs(ctx, raw, db.MaxSessionLimit)
	}
	if errors.Is(err, db.ErrSessionTrashed) {
		return view, invocationReasonSessionNotFound, nil
	}
	if err != nil {
		if _, ok := errors.AsType[*db.SessionIdentityError](err); ok {
			return view, invocationReasonSessionAmbiguous, nil
		}
		return view, "", err
	}
	for _, id := range ids {
		base, err := b.invocationBase(ctx, id)
		if err != nil {
			if _, ok := errors.AsType[*db.SessionIdentityError](err); ok {
				return view, invocationReasonSessionAmbiguous, nil
			}
			return view, "", err
		}
		if base == "" {
			return view, invocationReasonNotIngested, nil
		}
		if parser.ProviderRawSessionIDFromFull(def, base) != raw {
			continue
		}
		s, err := b.db.GetSession(ctx, id)
		if err != nil {
			if _, ok := errors.AsType[*db.SessionIdentityError](err); ok {
				return view, invocationReasonSessionAmbiguous, nil
			}
			return view, "", err
		}
		if s == nil || s.Agent != string(def.Type) {
			continue
		}
		if len(view.Candidates) != 0 {
			return view, invocationReasonSessionAmbiguous, nil
		}
		view.Candidates = append(view.Candidates, id)
	}
	// A truncated suffix search cannot prove uniqueness or absence.
	if len(ids) == db.MaxSessionLimit {
		return view, invocationReasonNotIngested, nil
	}
	if len(view.Candidates) == 0 {
		return view, invocationReasonSessionNotFound, nil
	}
	queue := append([]string(nil), view.Candidates...)
	seen := map[string]bool{}
	for len(queue) > 0 {
		id := queue[0]
		queue = queue[1:]
		if seen[id] {
			continue
		}
		seen[id] = true
		var member invocationMember

		s, err := db.ReadInvocationChecked(ctx, b.db, id, func(s *db.Session, binding string) error {
			member = invocationMember{
				ID: id, Binding: binding, Agent: s.Agent, Version: s.DataVersion,
				Evidence: s.ExecutionEvidenceJSON, End: invocationString(s.EndedAt),
				Termination: invocationString(s.TerminationStatus),
				Revision:    invocationString(s.TranscriptRevision),
			}
			// Traverse in the same order on both passes. Only transcript-derived
			// values are reusable. The source, session metadata and edges are live.
			pos := len(view.Members)
			if pos < len(prior) && prior[pos].ID == id && prior[pos].Agent == member.Agent &&
				prior[pos].Revision == member.Revision && prior[pos].Binding == binding {
				member.invocationTranscript = prior[pos].invocationTranscript
			} else {
				msgs, err := b.db.GetAllMessages(ctx, id)
				if err != nil {
					return err
				}
				member.invocationTranscript = invocationCalls(msgs, s.Agent, at)
			}
			if len(member.Launches) == 0 {
				return nil
			}
			children, err := b.db.GetChildSessions(ctx, id)
			if err != nil {
				return err
			}
			launches := make(map[string]bool, len(member.Launches))
			for _, target := range member.Launches {
				launches[target] = true
			}
			for _, child := range children {
				if launches[child.ID] && child.Agent == s.Agent && child.RelationshipType == string(parser.RelSubagent) {
					member.Children = append(member.Children, child.ID)
				}
			}
			sort.Strings(member.Children)
			return nil
		})
		if _, identityChanged := errors.AsType[*db.SessionIdentityError](err); identityChanged || errors.Is(err, db.ErrSessionChanged) || errors.Is(err, db.ErrSessionRevisionUnavailable) {
			return view, invocationReasonNotIngested, nil
		}
		if err != nil {
			return view, "", err
		}
		if s == nil || member.Agent != string(def.Type) {
			return view, invocationReasonNotIngested, nil
		}
		view.Members = append(view.Members, member)
		queue = append(queue, member.Children...)
	}
	// Claude Parse joins continuation files before returning a result.
	// WriteSessionBatchContext publishes their messages and source paths
	// together, so a new join invalidates the checked transcript revision.
	// Parent links, in contrast, can be repaired after publication.
	if def.Type == parser.AgentClaude {
		repair, ok := b.db.(interface {
			SubagentRepairPendingFor(context.Context, []string) (bool, error)
		})
		if !ok {
			if len(view.Members[0].Launches) != 0 {
				return view, invocationReasonNotIngested, nil
			}
			return view, "", nil
		}
		var targets []string
		for _, m := range view.Members {
			targets = append(targets, m.ID)
			targets = append(targets, m.Launches...)
		}
		view.Repair, err = repair.SubagentRepairPendingFor(ctx, targets)
	}
	return view, "", err
}

func invocationCalls(msgs []db.Message, agent string, at time.Time) invocationTranscript {
	var member invocationTranscript
	var calls []db.ToolCall
	launchIDs := make(map[string]bool)
	low, high := at.Add(-invocationWindow), at.Add(invocationWindow)

	for mi, m := range msgs {
		mt := invocationTime(m.Timestamp)
		if mt.After(member.High) {
			member.High = mt
		}

		for _, c := range m.ToolCalls {
			c.MessageID = int64(mi)
			calls = append(calls, c)
			for _, e := range c.ResultEvents {
				if t := invocationTime(e.Timestamp); t.After(member.High) {
					member.High = t
				}
			}
			if agent == string(parser.AgentClaude) && c.Category == "Task" {
				// Claude attaches the first child for a tool-use ID to every
				// occurrence. A later reuse can also invalidate an earlier link.
				relevant := !invocationTime(c.StartedAt).After(high)
				if earlier, seen := launchIDs[c.ToolUseID]; seen && (earlier || relevant) {
					member.ReusedLaunch = true
				}
				launchIDs[c.ToolUseID] = relevant
				if relevant {
					member.Launches = append(member.Launches, c.SubagentSessionID)
				}
			}
		}
	}
	for _, state := range db.ShellCallStates(calls) {
		c := state.Call
		m := msgs[c.MessageID]
		member.Calls = append(member.Calls, invocationCall{
			State: state.State, Start: state.Start, End: state.End,
			Model: m.Model, Source: m.ModelSource,
			Direct: state.State == db.ShellBounded && state.Mode == parser.ExecutionShell &&
				!state.Start.After(high) && !state.End.Before(low) &&
				parser.DirectInvocation(c.InputJSON, "kata"),
			Empty: c.InputJSON == "", HasResults: len(c.ResultEvents) > 0,
		})
	}

	return member
}

func resolveInvocationModel(req InvocationModelRequest, at time.Time, view invocationFamily) *InvocationModelResult {
	unavailable := invocationUnavailable
	low, high := at.Add(-invocationWindow), at.Add(invocationWindow)
	if req.ArchiveStale {
		return unavailable(invocationReasonNotIngested)
	}
	overlap := func(start, end time.Time) bool {
		return (start.IsZero() || !start.After(high)) && (end.IsZero() || !end.Before(low))
	}
	var set []invocationCall
	waiting := view.Repair
	unusable := false
	for i, m := range view.Members {
		evidence, trusted := db.ExecutionEvidenceTrusted(m.Agent, m.Version, m.Evidence)
		if !trusted {
			return unavailable(invocationReasonIncomplete)
		}
		for _, e := range evidence {
			if e.Kind == "gap" && (e.Start.IsZero() || e.End.IsZero() || overlap(e.Start, e.End)) {
				return unavailable(invocationReasonIncomplete)
			}
			if e.Kind == "call" && overlap(e.Start, e.End) {
				set = append(set, invocationCall{Model: e.Model, Start: e.Start, End: e.End})
			}
		}
		end := invocationTime(m.End)
		ended := m.Termination == string(parser.TerminationAwaitingUser) && !end.IsZero() && end.Before(low)
		if !m.High.After(high) && (i == 0 || !ended) {
			waiting = true
		}
		if m.ReusedLaunch {
			waiting = true
		}
		for _, launch := range m.Launches {
			if _, found := slices.BinarySearch(m.Children, launch); !found {
				waiting = true
			}
		}
		for _, c := range m.Calls {
			// A merged Claude message can be later than the actual call.
			if c.Start.After(high) {
				continue
			}
			if !c.HasResults {
				waiting = true
			}
			if c.State == db.ShellUnusable {
				unusable = true
				continue
			}
			if overlap(c.Start, c.End) {
				if c.Empty {
					return unavailable(invocationReasonRedacted)
				}
				set = append(set, c)
			}
		}
	}
	if waiting {
		return unavailable(invocationReasonNotIngested)
	}
	if unusable {
		return unavailable(invocationReasonAmbiguous)
	}
	direct := false
	for _, c := range set {
		direct = direct || c.Direct && c.State == db.ShellBounded
	}
	if !direct {
		return unavailable(invocationReasonNotFound)
	}
	// No producer fixture establishes that the shell environment carries
	// the stored call ID. Every overlapping call must agree.
	model := set[0].Model
	for _, c := range set {
		if c.Model != model {
			return unavailable(invocationReasonAmbiguous)
		}
	}
	if model == "" {
		return unavailable(invocationReasonNoModel)
	}
	if model == "<synthetic>" {
		return unavailable(invocationReasonSynthetic)
	}
	for _, c := range set {
		if c.Source != "entry" && c.Source != "turn" {
			return unavailable(invocationReasonInherited)
		}
	}
	return &InvocationModelResult{State: "recorded", Agent: req.Agent, Model: model, MatchedBy: "window"}
}
