package main

import (
	"fmt"
	"path/filepath"
	"strings"
	"time"

	"github.com/hollis-labs/tether/internal/workerruntime"
	"github.com/spf13/cobra"
)

func workspaceGCCommand(root *string) *cobra.Command {
	var gone []string
	var idleDays int
	var apply bool
	cmd := &cobra.Command{
		Use:   "workspace-gc",
		Short: "Remove idle, fully backed-up checkouts of repositories that no longer exist",
		Long: "Scans workspace_root for git checkouts whose CURRENT origin is one of the --gone repositories and removes a checkout only when it is idle, " +
			"clean, not in use and every ref is present in that repository's backup. Report-only unless --apply. Only the checkout is removed.",
		Args: cobra.NoArgs,
		RunE: func(c *cobra.Command, _ []string) error {
			ws := filepath.Join(*root, "workspaces")
			if cfg, err := workerruntime.Load(*root); err == nil && cfg.WorkspaceRoot != "" {
				ws = cfg.WorkspaceRoot
			}
			var repos []workerruntime.GoneRepo
			for _, g := range gone {
				slug, backup, ok := strings.Cut(g, "=")
				if !ok || slug == "" || backup == "" {
					return fmt.Errorf("--gone wants owner/repo=/path/to/backup.git, got %q", g)
				}
				repos = append(repos, workerruntime.GoneRepo{Slug: slug, Backup: backup})
			}
			if len(repos) == 0 {
				return fmt.Errorf("at least one --gone owner/repo=backup is required")
			}
			res, err := workerruntime.WorkspaceGC(c.Context(), workerruntime.WorkspaceGCOptions{Root: ws, Gone: repos, MinIdle: time.Duration(idleDays) * 24 * time.Hour, Apply: apply})
			if err != nil {
				return err
			}
			for _, r := range res {
				fmt.Fprintf(c.OutOrStdout(), "%s\t%s\t%dd\t%s\t%s\n", r.Action, r.Slug, r.IdleDays, r.Path, r.Reason)
			}
			return nil
		},
	}
	cmd.Flags().StringArrayVar(&gone, "gone", nil, "owner/repo=/path/to/bare/backup (repeatable)")
	cmd.Flags().IntVar(&idleDays, "idle-days", 30, "minimum days since the newest non-.git file changed")
	cmd.Flags().BoolVar(&apply, "apply", false, "delete (default: report only)")
	return cmd
}
