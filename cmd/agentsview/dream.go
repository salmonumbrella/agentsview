package main

import (
	"errors"
	"fmt"
	"text/tabwriter"

	"github.com/spf13/cobra"

	"go.kenn.io/agentsview/internal/config"
	"go.kenn.io/agentsview/internal/dream"
	"go.kenn.io/agentsview/internal/service"
	"go.kenn.io/agentsview/internal/servicehttp"
)

func newDreamCommand() *cobra.Command {
	var machine, date string
	cmd := &cobra.Command{
		Use: "dream", GroupID: groupData,
		Short: "Build and read daily dream decisions",
		Long: "Build or read an archive's daily dream decisions for one machine. " +
			"Building a digest requires opt-in and can incur OpenAI usage charges.",
		Example: "  agentsview dream digest --machine local --json",
	}
	flags := cmd.PersistentFlags()
	flags.StringVar(&machine, "machine", "", "Exact machine identity (required)")
	flags.StringVar(&date, "date", "", "Local date (YYYY-MM-DD)")
	flags.String("server", "", "Daemon URL for dream requests")
	flags.String("server-token-file", "", "File containing bearer token for explicit --server requests")
	flags.Bool("pg", false, "Read dream decisions from configured PostgreSQL")
	registerFormatFlags(flags)

	cmd.AddCommand(
		&cobra.Command{
			Use: "run", Short: "Build one digest (default yesterday)", Args: cobra.NoArgs,
			RunE: func(cmd *cobra.Command, _ []string) error {
				if pgReadRequested(cmd) {
					return errors.New("dream run writes to a source archive; --pg is read-only")
				}
				if err := service.ValidateDreamScope(machine, date); err != nil {
					return err
				}
				digest, err := runDream(cmd, machine, date)
				if err != nil {
					return err
				}
				return printDreamDigest(cmd, digest)
			},
		},
		newDreamReadCommand("digest", "Read a stored digest (default latest)", &machine, &date,
			func(cmd *cobra.Command, svc service.DreamService, machine, date string) error {
				digest, err := svc.DreamDigest(cmd.Context(), machine, date)
				if err != nil {
					return err
				}
				return printDreamDigest(cmd, digest)
			}),
		newDreamReadCommand("findings", "List a stored digest's findings (default latest)", &machine, &date,
			func(cmd *cobra.Command, svc service.DreamService, machine, date string) error {
				findings, err := svc.DreamFindings(cmd.Context(), machine, date)
				if err != nil {
					return err
				}
				return printDreamFindings(cmd, findings)
			}),
	)
	return cmd
}

func newDreamReadCommand(
	name, short string, machine, date *string,
	read func(*cobra.Command, service.DreamService, string, string) error,
) *cobra.Command {
	return &cobra.Command{
		Use: name, Short: short, Args: cobra.NoArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			if err := service.ValidateDreamScope(*machine, *date); err != nil {
				return err
			}
			svc, cleanup, err := resolveService(cmd)
			if err != nil {
				return err
			}
			defer cleanup()
			dreams, ok := svc.(service.DreamService)
			if !ok || !service.SupportsDream(svc) {
				return errors.New("this backend does not serve dream digests")
			}
			return read(cmd, dreams, *machine, *date)
		},
	}
}

func runDream(cmd *cobra.Command, machine, date string) (dream.Digest, error) {
	ctx := cmd.Context()
	host, token, err := selectedServer(cmd)
	if err != nil {
		return dream.Digest{}, err
	}
	if host != "" {
		return servicehttp.RunDream(ctx, host, token, machine, date)
	}
	cfg, err := config.LoadPFlagsFor(cmd.Flags(), config.ScopeLocal)
	if err != nil {
		return dream.Digest{}, fmt.Errorf("loading config: %w", err)
	}
	// A one-shot run can own the archive directly if there is no daemon.
	cfg.NoDaemonAutostart = true
	tr, err := ensureTransportContext(ctx, &cfg, transportIntentArchiveWrite, 0)
	if err != nil {
		return dream.Digest{}, err
	}
	if tr.Mode == transportHTTP {
		return servicehttp.RunDream(ctx, tr.URL, cfg.AuthToken, machine, date)
	}
	if tr.DirectReadOnly || cfg.RequireDaemon {
		return dream.Digest{}, errors.New("dream run requires access to the archive's writable daemon")
	}
	if !cfg.Dream.Enabled {
		return dream.Digest{}, fmt.Errorf("%w: set [dream] enabled = true in config.toml", dream.ErrDisabled)
	}
	if err := cfg.Dream.Validate(); err != nil {
		return dream.Digest{}, err
	}
	opts := cfg.DreamOptions()
	if cfg.ArchiveContent.UsageOnly() {
		return dream.Digest{}, errors.New("dream runs require an archive that stores derived text")
	}
	// Direct dream runs only use the archive and do not collect provider data.
	cfg.NoSync = true
	database, lock, err := openWriteDB(ctx, cfg)
	if err != nil {
		return dream.Digest{}, fmt.Errorf("opening database: %w", err)
	}
	defer closeWriteDB(database, lock)
	if database.NeedsResync() {
		return dream.Digest{}, errors.New("archive needs a rebuild before a dream run")
	}
	pending, err := database.ScopedUpgradePending(ctx)
	if err != nil {
		return dream.Digest{}, err
	}
	if pending {
		return dream.Digest{}, errors.New("archive upgrade is pending; finish archive ingestion before a dream run")
	}
	return dream.Run(ctx, database, opts, machine, date)
}

func printDreamDigest(cmd *cobra.Command, d dream.Digest) error {
	if outputFormat(cmd) == "json" {
		return writeArchiveJSON(cmd.OutOrStdout(), d)
	}
	note := ""
	if d.Truncated {
		note = " (candidate limit reached)"
	}
	_, err := fmt.Fprintf(cmd.OutOrStdout(), "%s %s (%s): %d findings%s\n", d.Machine, d.Date, d.Timezone, len(d.Findings), note)
	return err
}

func printDreamFindings(cmd *cobra.Command, result service.DreamFindings) error {
	if outputFormat(cmd) == "json" {
		return writeArchiveJSON(cmd.OutOrStdout(), result)
	}
	note := ""
	if result.Truncated {
		note = " (candidate limit reached)"
	}
	if _, err := fmt.Fprintf(cmd.OutOrStdout(), "%s %s%s\n", result.Machine, result.Date, note); err != nil {
		return err
	}
	w := tabwriter.NewWriter(cmd.OutOrStdout(), 0, 4, 2, ' ', 0)
	fmt.Fprintln(w, "DECISION\tDURABLE\tTYPE\tCANDIDATE")
	for _, item := range result.Findings {
		durable := ""
		if item.Durable != nil {
			durable = fmt.Sprintf("%.3f", *item.Durable)
		}
		fmt.Fprintf(w, "%s\t%s\t%s\t%s\n", item.Decision, durable, item.Type, item.Candidate.ID)
	}
	return w.Flush()
}
