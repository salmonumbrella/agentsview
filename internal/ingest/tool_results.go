package ingest

import (
	"context"
	"strings"

	"go.kenn.io/agentsview/internal/db"
	"go.kenn.io/agentsview/internal/parser"
)

// PairAndFilterContext attaches result carriers to calls and removes empty
// carrier messages without renumbering the remaining transcript.
func PairAndFilterContext(
	ctx context.Context, messages []db.Message, blocked map[string]bool,
) ([]db.Message, error) {
	if err := PairToolResultsContext(ctx, messages, blocked); err != nil {
		return nil, err
	}
	if err := PairToolResultEventSummariesContext(
		ctx, messages, blocked,
	); err != nil {
		return nil, err
	}
	filtered := messages[:0]
	for _, message := range messages {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		if message.Role == "user" && len(message.ToolResults) > 0 &&
			strings.TrimSpace(message.Content) == "" {
			continue
		}
		filtered = append(filtered, message)
	}
	return filtered, ctx.Err()
}

// PairToolResultsContext attaches transient result carriers by tool-use ID.
func PairToolResultsContext(
	ctx context.Context, messages []db.Message, blocked map[string]bool,
) error {
	groups := map[string]*parser.ResultOccurrenceGroup[*db.ToolCall]{}
	for i := range messages {
		if err := ctx.Err(); err != nil {
			return err
		}
		for j := range messages[i].ToolCalls {
			call := &messages[i].ToolCalls[j]
			if call.ToolUseID != "" {
				group := groups[call.ToolUseID]
				if group == nil {
					group = &parser.ResultOccurrenceGroup[*db.ToolCall]{}
					groups[call.ToolUseID] = group
				}
				group.Latest = call
				if call.StartedAt != "" {
					group.Timed = append(group.Timed, parser.ResultOccurrence[*db.ToolCall]{Call: call})
				}
			}
		}
	}
	for _, message := range messages {
		for j := range message.ToolCalls {
			call := &message.ToolCalls[j]
			if call.StartedAt != "" && call.ToolUseID != "" {
				group, ok := groups[call.ToolUseID]
				if !ok {
					continue
				}
				for k := range group.Timed {
					if group.Timed[k].Call == call {
						group.Timed[k].Seen = true
					}
				}
			}
		}
		if err := ctx.Err(); err != nil {
			return err
		}
		for _, result := range message.ToolResults {
			group := groups[result.ToolUseID]
			if group == nil {
				continue
			}
			call, _ := group.Choose(result.Terminal)
			if call == nil {
				continue
			}
			needDecode := result.Source != "" || !blocked[call.Category]
			var decoded string
			if needDecode {
				decoded = result.DecodedContent()
			}
			if result.Source != "" {
				event := db.ToolResultEvent{
					Terminal: result.Terminal, ProcessID: result.ProcessID, ToolUseID: result.ToolUseID, Source: result.Source,
					Status: result.Status, Content: decoded,
					Timestamp: message.Timestamp, EventIndex: len(call.ResultEvents),
				}
				// Pi carriers replace the previous output even when blank.
				// Keep that display rule while retaining every result timestamp.
				if message.SourceType == "toolResult" {
					event.SummaryParticipates = new(true)
				}
				event.ContentLength = db.ResolveResultContentLength(event.Content, result.ContentLength)
				db.PrepareToolResultEvent(&event)
				call.ResultEvents = append(call.ResultEvents, event)
			}
			call.ResultContentLength = result.ContentLength
			if !blocked[call.Category] {
				call.ResultContent = decoded
				call.ResultContentLength = db.ResolveResultContentLength(
					call.ResultContent, result.ContentLength,
				)
			}
		}
	}
	return ctx.Err()
}

// PairToolResultEventSummariesContext derives the canonical call summary from
// structured result events.
func PairToolResultEventSummariesContext(
	ctx context.Context, messages []db.Message, blocked map[string]bool,
) error {
	for i := range messages {
		if err := ctx.Err(); err != nil {
			return err
		}
		for j := range messages[i].ToolCalls {
			if err := pairToolCallResultSummaryContext(
				ctx, &messages[i].ToolCalls[j], blocked,
			); err != nil {
				return err
			}
		}
	}
	return ctx.Err()
}

// pairToolCallResultSummaryContext derives one call's summary from its
// structured result events, clearing the content of a blocked category.
func pairToolCallResultSummaryContext(
	ctx context.Context, call *db.ToolCall, blocked map[string]bool,
) error {
	if len(call.ResultEvents) == 0 {
		return nil
	}
	summary, err := SummarizeToolResultEventsContext(ctx, call.ResultEvents)
	if err != nil {
		return err
	}
	call.ResultContentLength = len(summary)
	if blocked[call.Category] {
		call.ResultContent = ""
		for k := range call.ResultEvents {
			call.ResultEvents[k].Content = ""
		}
		return nil
	}
	call.ResultContent = summary
	return nil
}

// SummarizeToolResultEventsContext returns the latest content per agent
// while preserving first-seen agent order and the last anonymous update.
func SummarizeToolResultEventsContext(
	ctx context.Context, events []db.ToolResultEvent,
) (string, error) {
	if len(events) == 0 {
		return "", ctx.Err()
	}
	type agentSummary struct {
		content string
	}
	latestByAgent := make(map[string]agentSummary)
	orderedAgents := make([]string, 0, len(events))
	lastAnonymous := ""
	hasAnonymous := false
	for _, event := range events {
		if err := ctx.Err(); err != nil {
			return "", err
		}
		if event.SummaryParticipates != nil {
			if !*event.SummaryParticipates {
				continue
			}
		} else if strings.TrimSpace(event.Content) == "" {
			continue
		}
		agentID := strings.TrimSpace(event.AgentID)
		if agentID == "" {
			hasAnonymous = true
			lastAnonymous = event.Content
			continue
		}
		if _, exists := latestByAgent[agentID]; !exists {
			orderedAgents = append(orderedAgents, agentID)
		}
		latestByAgent[agentID] = agentSummary{content: event.Content}
	}
	var summary string
	switch {
	case len(latestByAgent) == 1:
		summary = latestByAgent[orderedAgents[0]].content
		if hasAnonymous {
			summary += "\n\n" + lastAnonymous
		}
	case len(latestByAgent) == 0:
		summary = lastAnonymous
	default:
		parts := make([]string, 0, len(orderedAgents)+1)
		for _, agentID := range orderedAgents {
			parts = append(parts, agentID+":\n"+latestByAgent[agentID].content)
		}
		if hasAnonymous {
			parts = append(parts, lastAnonymous)
		}
		summary = strings.Join(parts, "\n\n")
	}
	return summary, ctx.Err()
}
