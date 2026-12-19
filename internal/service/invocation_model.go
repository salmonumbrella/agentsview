package service

import (
	"context"
	"errors"
	"reflect"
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
}

// InvocationModelResult contains model metadata or a fixed unavailable reason.
type InvocationModelResult struct {
	State     string `json:"state,omitempty"`
	Agent     string `json:"agent,omitempty"`
	Model     string `json:"model,omitempty"`
	MatchedBy string `json:"matched_by,omitempty"`
	Reason    string `json:"reason,omitempty"`
}

// Only top-level shell modes represented by testdata/invocation are accepted.
var provenCallIDModes = map[string]map[string]bool{
	"codex": {"exec_command": true, "shell": true},
	"omp":   {"bash": true},
}

type invocationCall struct {
	ID, Agent, Tool, Mode, State, Model, Source string
	Start, End, MessageTime                     time.Time
	Direct, Empty, HasResults                   bool
	Ordinal, Index                              int
}
type invocationMember struct {
	ID, Agent, Revision, End, Termination, Evidence string
	Version                                         int
	High                                            time.Time
	Calls                                           []invocationCall
	Launches                                        []string
	Children                                        []string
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
	if at.After(time.Now().Add(invocationClockSkew)) {
		return invocationUnavailable(invocationReasonClock), nil
	}
	if archive, ok := b.db.(interface{ ArchiveContent() config.ArchiveContent }); ok && archive.ArchiveContent().OmitsToolContent() {
		return invocationUnavailable(invocationReasonRedacted), nil
	}
	for range 2 {
		a, reason, err := b.invocationFamily(ctx, req, at)
		if err != nil {
			return nil, err
		}
		if reason != "" {
			return invocationUnavailable(reason), nil
		}
		z, reason, err := b.invocationFamily(ctx, req, at)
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

func (b *directBackend) invocationFamily(ctx context.Context, req InvocationModelRequest, at time.Time) (invocationFamily, string, error) {
	view := invocationFamily{}
	ids, err := b.rawSuffixIDs(ctx, req.SessionID, 8)
	if errors.Is(err, db.ErrSessionTrashed) {
		return view, invocationReasonSessionNotFound, nil
	}
	if err != nil {
		if _, ok := errors.AsType[*db.SessionIdentityError](err); ok {
			return view, invocationReasonSessionAmbiguous, nil
		}
		return view, "", err
	}
	if len(ids) >= 8 {
		return view, invocationReasonSessionAmbiguous, nil
	}
	def, ok := parser.AgentByType(parser.AgentType(req.Agent))
	if !ok {
		return view, invocationReasonSessionNotFound, nil
	}
	for _, id := range ids {
		s, err := b.db.GetSession(ctx, id)
		if err != nil {
			if _, ok := errors.AsType[*db.SessionIdentityError](err); ok {
				return view, invocationReasonSessionAmbiguous, nil
			}
			return view, "", err
		}
		if s == nil || s.Agent != req.Agent {
			continue
		}
		base, _, _ := strings.Cut(id, "~")
		if parser.ProviderRawSessionIDFromFull(def, id) == req.SessionID || parser.ProviderRawSessionIDFromFull(def, base) == req.SessionID {
			view.Candidates = append(view.Candidates, id)
		}
	}
	sort.Strings(view.Candidates)
	if len(view.Candidates) == 0 {
		return view, invocationReasonSessionNotFound, nil
	}
	if len(view.Candidates) > 1 {
		return view, invocationReasonSessionAmbiguous, nil
	}
	if repair, ok := b.db.(interface {
		SubagentRepairPending(context.Context) (bool, error)
	}); ok {
		view.Repair, err = repair.SubagentRepairPending(ctx)
		if err != nil {
			return view, "", err
		}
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
		var children []db.Session
		s, err := db.ReadSessionChecked(ctx, b.db, id, func(s *db.Session) error {
			member = invocationMember{ID: id, Agent: s.Agent, Version: s.DataVersion, Evidence: s.ExecutionEvidenceJSON, End: invocationString(s.EndedAt), Termination: invocationString(s.TerminationStatus), Revision: invocationString(s.TranscriptRevision)}
			msgs, err := b.db.GetAllMessages(ctx, id)
			if err != nil {
				return err
			}
			children = nil
			if s.Agent == string(parser.AgentClaude) {
				children, err = b.db.GetChildSessions(ctx, id)
				if err != nil {
					return err
				}
			}
			var calls []db.ToolCall
			owners := map[int64]db.Message{}
			for mi, m := range msgs {
				m.ID = int64(mi + 1)
				mt := invocationTime(m.Timestamp)
				if mt.After(member.High) {
					member.High = mt
				}
				owners[m.ID] = m
				for _, c := range m.ToolCalls {
					c.MessageID = m.ID
					calls = append(calls, c)
					for _, e := range c.ResultEvents {
						if t := invocationTime(e.Timestamp); t.After(member.High) {
							member.High = t
						}
					}
					start := invocationTime(c.StartedAt)
					if start.IsZero() {
						start = mt
					}
					if s.Agent == string(parser.AgentClaude) && c.Category == "Task" && !start.After(at.Add(invocationWindow)) {
						member.Launches = append(member.Launches, c.SubagentSessionID)
					}
				}
			}
			for _, state := range db.ShellCallStates(calls) {
				c := state.Call
				m := owners[c.MessageID]
				member.Calls = append(member.Calls, invocationCall{ID: c.ToolUseID, Agent: s.Agent, Tool: c.ToolName, Mode: state.Mode, State: state.State, Start: state.Start, End: state.End, MessageTime: invocationTime(m.Timestamp), Model: m.Model, Source: m.ModelSource, Direct: state.Mode == parser.ExecutionShell && parser.DirectInvocation(c.InputJSON, "kata"), Empty: c.InputJSON == "", HasResults: len(c.ResultEvents) > 0, Ordinal: m.Ordinal, Index: c.CallIndex})
			}
			for _, child := range children {
				if child.Agent == s.Agent && child.RelationshipType == string(parser.RelSubagent) {
					for _, m := range msgs {
						for _, c := range m.ToolCalls {
							if c.Category == "Task" && c.SubagentSessionID == child.ID {
								member.Children = append(member.Children, child.ID)
							}
						}
					}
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
		if s == nil {
			return view, invocationReasonNotIngested, nil
		}
		view.Members = append(view.Members, member)
		queue = append(queue, member.Children...)
	}
	return view, "", nil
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
		if !db.ExecutionEvidenceTrusted(m.Agent, m.Version, m.Evidence) {
			return unavailable(invocationReasonIncomplete)
		}
		for _, e := range db.ExecutionEvidence(db.Session{ExecutionEvidenceJSON: m.Evidence}) {
			if e.Kind == "gap" && (e.Start.IsZero() || e.End.IsZero() || overlap(e.Start, e.End)) {
				return unavailable(invocationReasonIncomplete)
			}
			if e.Kind == "call" && overlap(e.Start, e.End) {
				set = append(set, invocationCall{Mode: e.Mode, Model: e.Model, Start: e.Start, End: e.End})
			}
		}
		ended := m.Termination == string(parser.TerminationAwaitingUser) && !invocationTime(m.End).IsZero() && !invocationTime(m.End).After(high)
		if !m.High.After(high) && (i == 0 || !ended) {
			waiting = true
		}
		for _, launch := range m.Launches {
			found := false
			for _, child := range m.Children {
				if child == launch {
					found = true
				}
			}
			if !found {
				waiting = true
			}
		}
		for _, c := range m.Calls {
			start := c.Start
			if start.IsZero() {
				start = c.MessageTime
			}
			if !start.After(high) && !c.HasResults {
				waiting = true
			}
			if c.State == db.ShellUnusable {
				if start.IsZero() || !start.After(high) {
					unusable = true
				}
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
	proven := req.CallID != ""
	for _, c := range set {
		direct = direct || c.Direct && c.State == db.ShellBounded
		proven = proven && provenCallIDModes[c.Agent][c.Tool] && c.Mode == parser.ExecutionShell
	}
	if len(set) == 0 || !direct {
		return unavailable(invocationReasonNotFound)
	}
	matched := "window"
	if proven {
		var matches []invocationCall
		for _, c := range set {
			if c.ID == req.CallID {
				matches = append(matches, c)
			}
		}
		if len(matches) == 0 {
			return unavailable(invocationReasonNotFound)
		}
		if len(matches) != 1 || !matches[0].Direct || matches[0].State != db.ShellBounded {
			return unavailable(invocationReasonAmbiguous)
		}
		set = matches
		matched = "call_id"
	}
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
	return &InvocationModelResult{State: "recorded", Agent: req.Agent, Model: model, MatchedBy: matched}
}
