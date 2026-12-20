package main

import (
	"cmp"
	"encoding/json/v2"
	"errors"
	"fmt"
	"io"
	"maps"
	"os"
	"slices"
	"strings"
	"text/tabwriter"
	"time"

	"github.com/spf13/cobra"
	"go.kenn.io/agentsview/internal/config"
	"go.kenn.io/agentsview/internal/db"
)

func newSkillsUsageCommand() *cobra.Command {
	var order, inventory, skill string
	cmd := &cobra.Command{
		Use: "usage", Short: "Compare lifetime and recent skill use in the local archive",
		Args: cobra.NoArgs, SilenceUsage: true,
		RunE: func(cmd *cobra.Command, _ []string) error {
			if !slices.Contains([]string{"calls", "sessions", "last", "tokens"}, order) {
				return errors.New("sort must be calls, sessions, last or tokens")
			}
			if cmd.Flags().Changed("server") || cmd.Flags().Changed("server-token-file") {
				return errors.New("skills usage reads the local archive only")
			}
			var listings []skillListing
			if inventory != "" {
				data, err := os.ReadFile(inventory)
				if err != nil {
					return err
				}
				listings, err = parseSkillInventory(data)
				if err != nil {
					return fmt.Errorf("reading skill inventory: %w", err)
				}
			}
			cfg, err := config.LoadReadOnlyFor(config.ScopeLocal)
			if err != nil {
				return err
			}
			database, err := openReadOnlyDB(cmd.Context(), cfg)
			if err != nil {
				return err
			}
			defer database.Close()
			rows, err := database.SkillAnalyticsRows(cmd.Context(), db.AnalyticsFilter{Timezone: "UTC"})
			if err != nil {
				return err
			}
			report := buildSkillReport(rows, listings, time.Now().UTC(), order, skill)
			if outputFormat(cmd) == "json" {
				return writeArchiveJSON(cmd.OutOrStdout(), report)
			}
			return printSkillReport(cmd.OutOrStdout(), report)
		},
	}
	f := cmd.Flags()
	f.StringVar(&order, "sort", "calls", "Rank skills by calls, sessions, last or tokens")
	f.StringVar(&inventory, "inventory", "", "Current listing estimates from skillshare analyze --json")
	f.StringVar(&skill, "skill", "", "Show one exact skill name and its session IDs")
	registerFormatFlags(f)
	return cmd
}

type skillListing struct {
	name, agent string
	tokens      int
}

// Accept the existing per-target export without depending on Skillshare or
// reading any of the paths named in the inventory.
func parseSkillInventory(data []byte) ([]skillListing, error) {
	var file struct {
		Targets []struct {
			Name   string `json:"name"`
			Skills []struct {
				Name   string `json:"name"`
				Tokens *int   `json:"description_tokens"`
			} `json:"skills"`
		} `json:"targets"`
	}
	if err := json.Unmarshal(data, &file); err != nil {
		return nil, err
	}
	if file.Targets == nil {
		return nil, errors.New("expected targets from skillshare analyze --json")
	}
	var result []skillListing
	seen := map[[2]string]bool{}
	for _, t := range file.Targets {
		for _, s := range t.Skills {
			if t.Name == "" || s.Name == "" || s.Tokens == nil || *s.Tokens < 0 {
				return nil, errors.New("invalid target, skill or description_tokens")
			}
			key := [2]string{t.Name, s.Name}
			if seen[key] {
				return nil, fmt.Errorf("ambiguous inventory entry %q for %q", s.Name, t.Name)
			}
			seen[key] = true
			result = append(result, skillListing{s.Name, t.Name, *s.Tokens})
		}
	}
	return result, nil
}

type skillHistory struct {
	Observed   bool            `json:"has_agent_history"`
	Breakdown  []*skillHistory `json:"by_agent,omitempty"`
	Name       string          `json:"name"`
	Agent      string          `json:"agent,omitempty"`
	Calls      int             `json:"calls"`
	Recent     int             `json:"last_30_days"`
	Sessions   int             `json:"sessions"`
	Last       time.Time       `json:"last_used,omitzero"`
	Tokens     *int            `json:"listing_tokens,omitzero"`
	SessionIDs []string        `json:"session_ids,omitempty"`
}
type skillSpan struct {
	First time.Time `json:"first,omitzero"`
	Last  time.Time `json:"last,omitzero"`
}
type skillReport struct {
	AsOf     time.Time            `json:"as_of"`
	Coverage map[string]skillSpan `json:"observed_skill_history"`
	Rows     []*skillHistory      `json:"skills"`
}

func buildSkillReport(rows []db.SkillAnalyticsRow, listings []skillListing, now time.Time, order, skill string) skillReport {
	out := skillReport{AsOf: now, Coverage: map[string]skillSpan{}}
	type key struct{ name, agent string }
	groups := map[key]*skillHistory{}
	get := func(k key) *skillHistory {
		if groups[k] == nil {
			groups[k] = &skillHistory{Name: k.name, Agent: k.agent}
		}
		return groups[k]
	}
	for _, l := range listings {
		if skill == "" || l.name == skill {
			get(key{l.name, l.agent}).Tokens = &l.tokens
		}
	}
	since := now.AddDate(0, 0, -30)
	// A call can repeat in the same session, including at different timestamps.
	sessions := map[*skillHistory]map[string]bool{}
	for _, r := range rows {
		at, valid := db.LocalTime(r.LastUsedAt, time.UTC)
		span := out.Coverage[r.Agent]
		if valid {
			if span.First.IsZero() || at.Before(span.First) {
				span.First = at
			}
			if at.After(span.Last) {
				span.Last = at
			}
		}
		out.Coverage[r.Agent] = span
		if skill != "" && r.SkillName != skill {
			continue
		}
		h := get(key{r.SkillName, r.Agent})
		h.Calls += r.Count
		if valid && !at.Before(since) && !at.After(now) {
			h.Recent += r.Count
		}
		if at.After(h.Last) {
			h.Last = at
		}
		if sessions[h] == nil {
			sessions[h] = map[string]bool{}
		}
		if r.SessionID != "" {
			sessions[h][r.SessionID] = true
		}
	}
	totals := map[string]*skillHistory{}
	for _, h := range groups {
		_, h.Observed = out.Coverage[h.Agent]
		h.Sessions = len(sessions[h])
		if skill != "" {
			h.SessionIDs = slices.Sorted(maps.Keys(sessions[h]))
		}
		total := totals[h.Name]
		if total == nil {
			total = &skillHistory{Name: h.Name}
			totals[h.Name] = total
			out.Rows = append(out.Rows, total)
		}
		total.Breakdown = append(total.Breakdown, h)
		total.Observed = total.Observed || h.Observed
		total.Calls += h.Calls
		total.Recent += h.Recent
		// Session IDs belong to one agent. Repeated calls within it count once.
		total.Sessions += h.Sessions
		if h.Last.After(total.Last) {
			total.Last = h.Last
		}
		// Each agent has its own prompt. Rank by the largest current listing
		// rather than adding costs from unrelated conversations.
		if h.Tokens != nil && (total.Tokens == nil || *h.Tokens > *total.Tokens) {
			total.Tokens = h.Tokens
		}
	}
	for _, total := range out.Rows {
		slices.SortFunc(total.Breakdown, func(a, b *skillHistory) int { return strings.Compare(a.Agent, b.Agent) })
	}
	slices.SortFunc(out.Rows, func(a, b *skillHistory) int {
		priority := cmp.Compare(b.Calls, a.Calls)
		switch order {
		case "sessions":
			priority = cmp.Compare(b.Sessions, a.Sessions)
		case "last":
			priority = b.Last.Compare(a.Last)
		case "tokens":
			value := func(h *skillHistory) int {
				if h.Tokens == nil {
					return -1
				}
				return *h.Tokens
			}
			priority = cmp.Compare(value(b), value(a))
		}
		return cmp.Or(priority, strings.Compare(a.Name, b.Name), strings.Compare(a.Agent, b.Agent))
	})
	return out
}

func printSkillReport(w io.Writer, report skillReport) error {
	tw := tabwriter.NewWriter(w, 0, 4, 2, ' ', 0)
	for _, agent := range slices.Sorted(maps.Keys(report.Coverage)) {
		span := report.Coverage[agent]
		fmt.Fprintf(tw, "Observed skill calls for %q: %s to %s (UTC)\n", agent, skillDate(span.First), skillDate(span.Last))
	}
	fmt.Fprintln(tw, "SKILL\tAGENT\tCALLS\t30D\tSESSIONS\tLAST UTC\tTOKENS/TURN")
	for _, total := range report.Rows {
		if len(total.Breakdown) > 1 && total.Observed {
			fmt.Fprintf(tw, "%q\t(all)\t%d\t%d\t%d\t%s\t-\n", total.Name, total.Calls, total.Recent, total.Sessions, skillDate(total.Last))
		}
		for _, h := range total.Breakdown {
			tokens := "-"
			if h.Tokens != nil {
				tokens = fmt.Sprintf("~%d", *h.Tokens)
			}
			if !h.Observed {
				fmt.Fprintf(tw, "%q\t%q\tno data\t-\t-\t-\t%s\n", h.Name, h.Agent, tokens)
			} else {
				fmt.Fprintf(tw, "%q\t%q\t%d\t%d\t%d\t%s\t%s\n", h.Name, h.Agent, h.Calls, h.Recent, h.Sessions, skillDate(h.Last), tokens)
			}
			for _, id := range h.SessionIDs {
				fmt.Fprintf(tw, "  session %q\n", id)
			}
		}
	}
	return tw.Flush()
}

func skillDate(t time.Time) string {
	if t.IsZero() {
		return "-"
	}
	return t.Format(time.DateOnly)
}
