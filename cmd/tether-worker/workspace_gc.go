package main

import (
	"bytes"
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	"github.com/hollis-labs/tether/internal/workerruntime"
	"github.com/spf13/cobra"
)

// parseIdle accepts "30d", "12h" or any time.ParseDuration string.
func parseIdle(s string) (time.Duration, error) {
	if n, ok := strings.CutSuffix(s, "d"); ok {
		days, err := strconv.Atoi(n)
		if err != nil || days < 0 || days > 36500 {
			return 0, fmt.Errorf("--idle %q: want a number of days (0-36500), like 30d", s)
		}
		return time.Duration(days) * 24 * time.Hour, nil
	}
	d, err := time.ParseDuration(s)
	if err != nil || d < 0 {
		return 0, fmt.Errorf("--idle %q: want 30d or a non-negative duration", s)
	}
	return d, nil
}

func gb(n int64) string { return fmt.Sprintf("%.2f GB", float64(n)/1e9) }

func workspaceGCCommand(root *string) *cobra.Command {
	var idle, archiveDir string
	var keepDays int
	var apply bool
	cmd := &cobra.Command{
		Use:   "workspace-gc",
		Short: "Archive idle worker workspaces whole (tar.zst), verify the archive, then delete them",
		Long: "Scans workspace_root for idle workspaces: every directory below it whose newest mtime anywhere in the tree is older than --idle, " +
			"with no live tether-worker session and no process whose working directory is inside it. Each is written whole (.git, ignored and untracked files, " +
			"rebase/merge/stash state, .scratch) to <archive-dir>/<YYYYMMDD>/<workspace>.tar.zst, leaving out only regenerable caches (node_modules, the Go module " +
			"and build caches, directories named .cache); exclusions and their bytes go in that directory's manifest.json. The archive must pass `zstd -t` and hold exactly " +
			"the walked entries minus the excluded ones, and the tree must be unchanged, before the workspace is deleted; otherwise it is kept and the reason printed. " +
			"With --apply, archive date directories older than --keep-days that this tool wrote are removed. Report-only unless --apply.",
		Args: cobra.NoArgs,
		RunE: func(c *cobra.Command, _ []string) error {
			ws := filepath.Join(*root, "workspaces")
			if cfg, err := workerruntime.Load(*root); err == nil && cfg.WorkspaceRoot != "" {
				ws = cfg.WorkspaceRoot
			}
			minIdle, err := parseIdle(idle)
			if err != nil {
				return err
			}
			if keepDays < 1 {
				return fmt.Errorf("--keep-days must be at least 1")
			}
			now := time.Now()
			res, err := workerruntime.WorkspaceGC(c.Context(), workerruntime.WorkspaceGCOptions{
				Root: ws, ArchiveDir: archiveDir, HostsDir: filepath.Join(*root, "hosts"),
				MinIdle: minIdle, KeepDays: keepDays, Apply: apply, Now: now,
			})
			var out bytes.Buffer
			var nDel, nSkip int
			var src, excl, arch int64
			fmt.Fprintf(&out, "decision\tworkspace\tidle_days\tbytes\texcluded_bytes\tarchive_bytes\tarchive\treason\n")
			for _, r := range res {
				fmt.Fprintf(&out, "%s\t%s\t%d\t%d\t%d\t%d\t%s\t%s\n", r.Action, r.Workspace, r.IdleDays, r.Bytes, r.ExcludedB, r.ArchiveBytes, archiveCol(r), r.Reason)
				if r.Action == "skip" {
					nSkip++
					continue
				}
				nDel++
				src += r.Bytes
				excl += r.ExcludedB
				arch += r.ArchiveBytes
			}
			mode, verb := "report-only", "would archive+delete"
			if apply {
				mode, verb = "apply", "archived+deleted"
			}
			fmt.Fprintf(&out, "\n# %s: %d workspaces scanned, %s %d (%s archived source, %s excluded caches", mode, len(res), verb, nDel, gb(src), gb(excl))
			if apply {
				fmt.Fprintf(&out, ", %s of verified archives", gb(arch))
			}
			fmt.Fprintf(&out, "), kept %d\n", nSkip)
			if err != nil {
				fmt.Fprintf(&out, "# error: %v\n", err)
			}
			_, _ = c.OutOrStdout().Write(out.Bytes())
			if apply && len(res) > 0 { // keep the run's output next to its archives
				dir := filepath.Join(archiveDirOrDefault(archiveDir), now.UTC().Format("20060102"))
				if os.MkdirAll(dir, 0o700) == nil {
					_ = os.WriteFile(filepath.Join(dir, "apply-"+now.UTC().Format("150405Z")+".txt"), out.Bytes(), 0o600)
				}
			}
			return err
		},
	}
	cmd.Flags().StringVar(&idle, "idle", "30d", "idle threshold: the newest mtime anywhere in the workspace must be older (e.g. 30d, 720h)")
	cmd.Flags().StringVar(&archiveDir, "archive-dir", workerruntime.DefaultGCArchiveDir, "where <YYYYMMDD>/<workspace>.tar.zst and manifest.json are written")
	cmd.Flags().IntVar(&keepDays, "keep-days", 90, "with --apply, remove archive date dirs this tool wrote that are older than this")
	cmd.Flags().BoolVar(&apply, "apply", false, "archive, verify and delete (default: report only)")
	return cmd
}

func archiveDirOrDefault(d string) string {
	if d == "" {
		return workerruntime.DefaultGCArchiveDir
	}
	return d
}

func archiveCol(r workerruntime.GCResult) string {
	if r.Action == "skip" && r.Archive != "" && r.ArchiveBytes == 0 {
		return "-"
	}
	return r.Archive
}
