package db

import (
	"encoding/json/v2"
	"slices"
	"strings"
	"time"

	"go.kenn.io/agentsview/internal/parser"
)

const (
	ShellBounded  = "bounded"
	ShellOpen     = "open"
	ShellUnusable = "unusable"
)

// ShellCallState holds the execution interval recorded for one call.
type ShellCallState struct {
	Call  ToolCall
	Mode  string
	State string
	Start time.Time
	End   time.Time
}

func executionInstant(value string) (time.Time, bool) {
	instant, err := time.Parse(time.RFC3339Nano, value)
	return instant, err == nil && strings.Contains(value, ".")
}

// ShellCallStates derives intervals using only positive terminal evidence.
func ShellCallStates(calls []ToolCall) []ShellCallState {
	counts := make(map[string]int)
	for _, call := range calls {
		counts[call.ToolUseID]++
	}
	var states []ShellCallState
	for i, call := range calls {
		mode := parser.ExecutionMode(call.ToolName, call.Category, call.InputJSON)
		if mode == "" {
			continue
		}
		state := ShellCallState{Call: call, Mode: mode, State: ShellUnusable}
		start, valid := executionInstant(call.StartedAt)
		state.Start = start
		if !valid || counts[call.ToolUseID] > 1 {
			states = append(states, state)
			continue
		}
		state.State = ShellOpen
		if parser.DetachedCommand(call.InputJSON) {
			states = append(states, state)
			continue
		}
		var terminal []ToolResultEvent
		var process string
		ambiguousProcess := false
		for _, event := range call.ResultEvents {
			if event.Terminal {
				terminal = append(terminal, event)
			}
			if event.ProcessID != "" {
				if process != "" && process != event.ProcessID {
					ambiguousProcess = true
				}
				if process == "" {
					process = event.ProcessID
				}
			}
		}
		if ambiguousProcess {
			process = ""
		}
		if len(terminal) == 0 && process != "" {
			for _, poll := range calls[i+1:] {
				ids := parser.ShellPollIDs(poll.ToolName, poll.InputJSON)
				if len(ids) != 1 || ids[0] != process || counts[poll.ToolUseID] > 1 {
					continue
				}
				if poll.ToolName == "exec" && len(parser.CodeModeToolCallRE.FindAllString(poll.InputJSON, -1)) != 1 {
					continue
				}
				pollStart, ok := executionInstant(poll.StartedAt)
				if !ok || pollStart.Before(start) {
					continue
				}
				for _, event := range poll.ResultEvents {
					if event.Terminal {
						end, valid := executionInstant(event.Timestamp)
						if valid && !end.Before(pollStart) {
							terminal = append(terminal, event)
						}
					}
				}
			}
		}
		for _, event := range terminal {
			end, ok := executionInstant(event.Timestamp)
			if !ok || end.Before(start) {
				state.State = ShellUnusable
				break
			}
			if state.End.IsZero() || end.Before(state.End) {
				state.End = end
				state.State = ShellBounded
			}
		}
		states = append(states, state)
	}
	return states
}

// EncodeExecutionEvidence stores session-owned execution evidence as JSON text.
func EncodeExecutionEvidence(evidence []parser.ExecutionEvidence) string {
	if len(evidence) == 0 {
		return ""
	}
	data, _ := json.Marshal(evidence)
	return string(data)
}

// ExecutionEvidence returns the session's archived execution evidence.
func ExecutionEvidence(session Session) []parser.ExecutionEvidence {
	var evidence []parser.ExecutionEvidence
	if session.ExecutionEvidenceJSON == "" {
		return nil
	}
	if err := json.Unmarshal([]byte(session.ExecutionEvidenceJSON), &evidence); err != nil {
		return []parser.ExecutionEvidence{{Kind: "gap", Reason: "invalid_execution_evidence"}}
	}
	return evidence
}

// ExecutionEvidenceTrusted excludes scoped-upgrade promotions without a reparse.
func ExecutionEvidenceTrusted(agent string, version int) bool {
	return version >= 237 && slices.Contains(dataVersionScopes[237], parser.AgentType(agent))
}
