package main

import (
	"encoding/json/jsontext"
	"encoding/json/v2"
	"errors"
	"fmt"
	"io"
	"slices"
	"text/tabwriter"

	"github.com/spf13/cobra"
	"go.kenn.io/agentsview/internal/db"
	"go.kenn.io/agentsview/internal/friction"
)

func newFrictionGroupsCommand() *cobra.Command {
	var kind, sessionID, format string
	var limit int
	var asJSON bool
	cmd := &cobra.Command{
		Use:          "groups",
		Short:        "Group stored tool failures or correction replies",
		Long:         "Rank error or correction groups from the local SQLite archive, an ordinary PostgreSQL replica, or an AgentsView server. This command does not run a review or change the archive.",
		Args:         cobra.NoArgs,
		SilenceUsage: true,
		RunE: func(cmd *cobra.Command, _ []string) error {
			if !slices.Contains(db.FrictionGroupKinds, kind) {
				return errors.New("--kind must be error or correction")
			}
			if format != "table" && format != "json" {
				return errors.New("--format must be table or json")
			}
			if limit < 1 || limit > db.MaxFrictionListLimit {
				return fmt.Errorf("--limit must be between 1 and %d", db.MaxFrictionListLimit)
			}
			fs, cleanup, err := resolveFrictionService(cmd)
			if err != nil {
				return err
			}
			defer cleanup()
			groups, err := fs.FrictionErrorGroups(cmd.Context(), kind, sessionID, limit)
			if err != nil {
				return err
			}
			if asJSON || format == "json" {
				return json.MarshalEncode(jsontext.NewEncoder(cmd.OutOrStdout()), groups)
			}
			return printFrictionGroups(cmd.OutOrStdout(), kind, groups)
		},
	}
	cmd.Flags().StringVar(&kind, "kind", string(friction.KindError), "Group error or correction findings")
	cmd.Flags().StringVar(&sessionID, "session", "", "Only findings in this session ID")
	cmd.Flags().IntVar(&limit, "limit", db.DefaultFrictionListLimit, "Maximum groups to display (1–1000)")
	cmd.Flags().StringVar(&format, "format", "table", "Output format: table or json")
	cmd.Flags().BoolVar(&asJSON, "json", false, "Print JSON (alias for --format json)")
	return cmd
}

func printFrictionGroups(out io.Writer, kind string, groups []db.FrictionErrorGroup) error {
	if len(groups) == 0 {
		_, err := fmt.Fprintf(out, "(no current friction %s groups)\n", kind)
		return err
	}
	w := tabwriter.NewWriter(out, 0, 4, 2, ' ', 0)
	if kind == string(friction.KindCorrection) {
		_, _ = fmt.Fprintln(w, "REPLIES\tSESSIONS\tLATEST (SESSION / MESSAGE)\tREPLY")
		for _, g := range groups {
			_, _ = fmt.Fprintf(w, "%d\t%d\t%s / %d\t%s\n", g.OccurrenceCount, g.SessionCount,
				friction.SanitizeDisplay(g.SessionID), g.MessageOrdinal, friction.SanitizeDisplay(g.ToolName))
		}
		return w.Flush()
	}
	_, _ = fmt.Fprintln(w, "CALLS\tSESSIONS\tLATEST CALL (SESSION / MESSAGE / CALL)\tERROR")
	for _, g := range groups {
		if g.CallIndex == nil {
			return errors.New("missing call index in friction error group")
		}
		_, _ = fmt.Fprintf(w, "%d\t%d\t%s / %d / %d\t%s\n", g.OccurrenceCount, g.SessionCount,
			friction.SanitizeDisplay(g.SessionID), g.MessageOrdinal, *g.CallIndex, friction.SanitizeDisplay(g.Title))
	}
	return w.Flush()
}
