package host

import (
	"context"

	libauth "github.com/hollis-labs/libs/security/auth"
)

// VerifiedPrincipal is the one provenance rule for a principal the host records or matches on a session:
// the launch Principal (lifecycle_bindings) and opened_by (launch grants on owner-, chat- and MCP-opened
// sessions). It is the principal the guard verified on ctx (Verified true) and nothing else: "" with no
// guard, for an unverified principal (permissive mode), and for the synthetic principal an auth-off guard
// stamps (libauth.OffModePrincipalID, not verified) or the "anonymous" local namespace.
//
// It is provenance only: the launch ledger's namespace (principalID, which keeps "anonymous" and the
// off-mode id so launch replay is unchanged) is not decided here.
func VerifiedPrincipal(ctx context.Context) string {
	p, ok := libauth.FromContext(ctx)
	if !ok || !p.Verified || !ValidPrincipal(p.ID) {
		return ""
	}
	return p.ID
}

// ValidPrincipal is false for an id that never counts as a verified principal: empty, "anonymous" or the
// auth-off synthetic operator. It is checked when a principal is written (VerifiedPrincipal, the ledger
// backfill) and again when one is matched (ownerOf, binding selectors, grant validation), so a stored or
// configured value of that kind (hand-edited, or from an earlier build) selects and reaches nothing.
func ValidPrincipal(id string) bool {
	return id != "" && id != "anonymous" && id != libauth.OffModePrincipalID
}
