package main

import (
	"encoding/json/jsontext"
	"encoding/json/v2"
	"errors"
	"fmt"
	"io"
	"strconv"

	"github.com/spf13/cobra"
	"go.kenn.io/agentsview/internal/db"
)

func newRecallRunsCommand() *cobra.Command {
	runs := recallHistoryCommand("runs", "List Recall runs, newest first")
	runs.AddCommand(recallHistoryCommand("show <id>", "Show a Recall run and its changes"))
	return runs
}

func newRecallChangesCommand() *cobra.Command {
	return recallHistoryCommand("changes", "List Recall changes, oldest first")
}

func recallHistoryCommand(use, short string) *cobra.Command {
	var q db.RecallHistoryQuery
	cmd := &cobra.Command{Use: use, Short: short, Args: cobra.NoArgs}
	if cmd.Name() == "show" {
		cmd.Args = cobra.ExactArgs(1)
	}
	cmd.Flags().StringVar(&q.Since, "since", "", "Include runs started or changes recorded at or after this RFC3339 timestamp")
	cmd.Flags().IntVar(&q.Limit, "limit", 0, "Maximum results per page")
	cmd.Flags().StringVar(&q.Cursor, "cursor", "", "Continue from a previous next_cursor")
	cmd.RunE = func(cmd *cobra.Command, args []string) error {
		var id int64
		if len(args) > 0 {
			n, err := strconv.ParseInt(args[0], 10, 64)
			if err != nil || n <= 0 {
				return errors.New("invalid Recall run ID")
			}
			id = n
		}
		svc, cleanup, err := resolveRecallEntryService(cmd)
		if err != nil {
			return err
		}
		defer cleanup()
		ctx := cmd.Context()
		var result any
		var runs []db.RecallRun
		var changes []db.RecallChange
		var cursor string
		switch cmd.Name() {
		case "runs":
			page, err := svc.ListRecallRuns(ctx, q)
			if err != nil {
				return err
			}
			result, runs, cursor = page, page.Runs, page.NextCursor
		case "show":
			page, err := svc.GetRecallRun(ctx, id, q)
			if err != nil {
				return err
			}
			if page == nil {
				return fmt.Errorf("Recall run %d not found", id)
			}
			result, runs, changes, cursor = page, []db.RecallRun{page.Run}, page.Changes, page.NextCursor
		case "changes":
			page, err := svc.ListRecallChanges(ctx, q)
			if err != nil {
				return err
			}
			result, changes, cursor = page, page.Changes, page.NextCursor
		}
		out := cmd.OutOrStdout()
		if outputFormat(cmd) == "json" {
			return json.MarshalEncode(jsontext.NewEncoder(out), result)
		}
		printRecallHistory(out, runs, changes, cursor)
		return nil
	}
	return cmd
}

func printRecallHistory(out io.Writer, runs []db.RecallRun, changes []db.RecallChange, cursor string) {
	for _, r := range runs {
		fmt.Fprintf(out, "%d  %s  %s  %s  %s  total=%d created=%d removed=%d superseded=%d revoked=%d reviewed=%d\n",
			r.ID, sanitizeTerminal(r.StartedAt), sanitizeTerminal(r.Kind), sanitizeTerminal(r.Status), sanitizeTerminal(r.Generation), r.Total, r.Created, r.Removed, r.Superseded, r.Revoked, r.Reviewed)
	}
	for _, c := range changes {
		fmt.Fprintf(out, "%s  run=%d  %s  %s  %s  %s", sanitizeTerminal(c.ChangedAt), c.RunID, sanitizeTerminal(c.Kind), sanitizeTerminal(c.EntryID), sanitizeTerminal(c.State), sanitizeTerminal(c.Reason))
		if c.ReplacedBy != "" {
			fmt.Fprintf(out, "  replaced_by=%s", sanitizeTerminal(c.ReplacedBy))
		}
		if c.SupersededByRun != 0 {
			fmt.Fprintf(out, "  superseded_by_run=%d", c.SupersededByRun)
		}
		fmt.Fprintln(out)
		if c.PreviousTitle != "" || c.PreviousBody != "" {
			fmt.Fprintf(out, "  %s\n  %s\n", sanitizeTerminal(c.PreviousTitle), sanitizeTerminal(c.PreviousBody))
		}
	}
	if cursor != "" {
		fmt.Fprintf(out, "next_cursor: %s\n", cursor)
	}
}
