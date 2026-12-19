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
		if call.ToolUseID != "" {
			counts[call.ToolUseID]++
		}
	}
	polls := make(map[string][]int)
	for i, call := range calls {
		ids := parser.ShellPollIDs(call.ToolName, call.InputJSON)
		if len(ids) == 1 && call.ToolUseID != "" && counts[call.ToolUseID] == 1 && (call.ToolName != "exec" || len(parser.CodeModeToolCallRE.FindAllString(call.InputJSON, -1)) == 1) {
			polls[ids[0]] = append(polls[ids[0]], i)
		}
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
		if !valid || call.ToolUseID == "" || counts[call.ToolUseID] > 1 {
			states = append(states, state)
			continue
		}
		state.State = ShellOpen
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
			for _, pollIndex := range polls[process] {
				if pollIndex <= i {
					continue
				}
				poll := calls[pollIndex]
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

// ExecutionEvidence returns evidence only when its version and encoding are trusted.
func ExecutionEvidence(session Session) ([]parser.ExecutionEvidence, bool) {
	return ExecutionEvidenceTrusted(session.Agent, session.DataVersion, session.ExecutionEvidenceJSON)
}

// ExecutionEvidenceTrusted decodes evidence from versions that reparsed this provider.
func ExecutionEvidenceTrusted(agent string, version int, stored string) ([]parser.ExecutionEvidence, bool) {
	if version < 237 || version > dataVersion || !slices.Contains(dataVersionScopes[237], parser.AgentType(agent)) {
		return nil, false
	}
	var evidence []parser.ExecutionEvidence
	if stored != "" && json.Unmarshal([]byte(stored), &evidence) != nil {
		return nil, false
	}
	return evidence, true
}

func hasOpenExecutionGap(agent string, version int, stored string) bool {
	evidence, _ := ExecutionEvidenceTrusted(agent, version, stored)
	return slices.ContainsFunc(evidence, func(item parser.ExecutionEvidence) bool {
		return item.Kind == "gap" && item.Reason == "skipped_record" && item.End.IsZero()
	})
}
