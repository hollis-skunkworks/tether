package host

import (
	"context"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"testing"

	libauth "github.com/hollis-labs/libs/security/auth"
)

// One provenance rule (VerifiedPrincipal / ValidPrincipal) for the launch Principal and opened_by:
// verified, and never "", "anonymous" or the auth-off operator.
func TestVerifiedPrincipalRule(t *testing.T) {
	ctx := func(p libauth.Principal) context.Context { return libauth.WithPrincipal(context.Background(), p) }
	for name, c := range map[string]struct {
		ctx  context.Context
		want string
	}{
		"none":              {context.Background(), ""},
		"unverified":        {ctx(libauth.Principal{ID: "agent:x/y"}), ""},
		"verified empty":    {ctx(libauth.Principal{Verified: true}), ""},
		"verified anon":     {ctx(libauth.Principal{Verified: true, ID: "anonymous"}), ""},
		"off-mode":          {ctx(libauth.Principal{ID: libauth.OffModePrincipalID, Kind: libauth.KindOperator}), ""},
		"off-mode verified": {ctx(libauth.Principal{Verified: true, ID: libauth.OffModePrincipalID}), ""},
		"verified":          {ctx(libauth.Principal{Verified: true, ID: "agent:x/y"}), "agent:x/y"},
	} {
		if got := VerifiedPrincipal(c.ctx); got != c.want {
			t.Errorf("%s: %q, want %q", name, got, c.want)
		}
	}
}

// A launch through a guard that did not verify its caller (the real auth-off guard, or an unverified
// principal) records no launch Principal on the session or on disk. The ledger namespace, and with it
// launch replay, is unchanged: a retry under the same caller replays the same session.
func TestLaunchPrincipalNeverSyntheticOrUnverified(t *testing.T) {
	for name, guard := range map[string]func(*testing.T) func(next http.Handler) http.Handler{
		"auth-off":   offModeGuard,
		"unverified": func(*testing.T) func(http.Handler) http.Handler { return stampUnverified(pLaunchO) },
	} {
		t.Run(name, func(t *testing.T) {
			e := newOpenedByEnv(t, func(e *openedByEnv) { e.launchGuard = guard(t) })
			body := `{"launch_id":"launch-prov-1"}`
			c, v := e.asLauncher("", "POST", "/seats/skills/sessions", body)
			if c != 200 {
				t.Fatalf("launch: %d %v", c, v)
			}
			id := v["id"].(string)
			if st, err := e.h.Status(id); err != nil || st.ID != id || st.Principal != "" {
				t.Fatalf("launch record %q (err %v): Principal %q recorded", st.ID, err, st.Principal)
			}
			// Replay is unchanged: the same caller and launch_id return the same session.
			if c, v := e.asLauncher("", "POST", "/seats/skills/sessions", body); c != 200 || v["id"] != id || v["replayed"] != true {
				t.Fatalf("replay: %d %v", c, v)
			}
			if err := e.h.persistDurable(); err != nil {
				t.Fatal(err)
			}
			raw, err := os.ReadFile(filepath.Join(e.root, "data", "sessions.json"))
			if err != nil {
				t.Fatal(err)
			}
			for _, bad := range []string{libauth.OffModePrincipalID, `"principal"`, pLaunchO} {
				if strings.Contains(string(raw), bad) {
					t.Fatalf("sessions.json holds %s:\n%s", bad, raw)
				}
			}
			// After a restart the ledger backfill runs. The auth-off operator is reserved and never promoted.
			// An unverified NON-reserved id (pLaunchO here) is promoted from its ledger namespace: a documented,
			// accepted limitation of the backfill, which trusts the namespace of legacy records. The stock libauth
			// guard never stamps a non-reserved id without verifying it, so no production HTTP path gets here;
			// only a custom guard could (TODO(follow-up) at backfillPrincipals: mark modern launches in the ledger).
			e.restart()
			want := ""
			if name == "unverified" {
				want = pLaunchO // the scoped behaviour, asserted so a change to it is deliberate
			}
			if st, err := e.h.Status(id); err != nil || st.ID != id || st.Principal != want {
				t.Fatalf("after restart: record %q (err %v): Principal %q, want %q", st.ID, err, st.Principal, want)
			}
		})
	}
}

// The ledger backfill never writes an unverifiable namespace as a Principal; such sessions count as skipped.
func TestBackfillSkipsUnverifiableNamespaces(t *testing.T) {
	e := newOpenedByEnv(t)
	owners := map[string]string{}
	var ids []string
	for _, ns := range []string{libauth.OffModePrincipalID, "anonymous", "", pLaunchO} {
		st, err := e.h.OpenSession(context.Background(), "skills")
		if err != nil {
			t.Fatal(err)
		}
		owners[st.ID] = ns
		ids = append(ids, st.ID)
	}
	if err := e.h.backfillPrincipals(owners); err != nil {
		t.Fatal(err)
	}
	for i, id := range ids {
		st, err := e.h.Status(id)
		if err != nil || st.ID != id {
			t.Fatalf("record %s missing: %v", id, err)
		}
		want := ""
		if i == 3 {
			want = pLaunchO
		}
		if st.Principal != want {
			t.Errorf("namespace %q: Principal %q, want %q", owners[id], st.Principal, want)
		}
	}
	if b := e.h.PrincipalBackfill(); b["backfilled"] != 1 || b["skipped"] != 3 {
		t.Errorf("backfill outcome %v, want 1 backfilled and 3 skipped", b)
	}
}

// Grants name verified principals only: never "anonymous" or the auth-off operator, on either side.
func TestLaunchGrantRefusesUnverifiablePrincipals(t *testing.T) {
	for _, bad := range []string{"anonymous", libauth.OffModePrincipalID} {
		for _, g := range []LaunchGrant{{bad, pSession, "read"}, {pLaunchT, bad, "control"}} {
			if err := g.Validate(); err == nil {
				t.Errorf("grant %+v accepted", g)
			}
		}
	}
	if err := (LaunchGrant{pLaunchT, pSession, "control"}).Validate(); err != nil {
		t.Errorf("valid grant refused: %v", err)
	}
}
