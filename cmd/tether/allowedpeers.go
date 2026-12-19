package main

import (
	"encoding/json"
	"fmt"
	"log/slog"
	"net/http"
	"net/netip"
	"strings"
)

// parseAllowedPeers reads tether.allowed_peers: CIDR prefixes, or bare addresses meaning a single
// host (/32 or /128). An entry that is neither, or carries an IPv6 zone, is refused, naming it.
func parseAllowedPeers(entries []string) ([]netip.Prefix, error) {
	var out []netip.Prefix
	for _, e := range entries {
		s := strings.TrimSpace(e)
		if strings.Contains(s, "%") {
			return nil, fmt.Errorf("tether: allowed_peers entry %q: zones are not allowed", e)
		}
		if strings.Contains(s, "/") {
			p, err := netip.ParsePrefix(s)
			if err != nil {
				return nil, fmt.Errorf("tether: allowed_peers entry %q is not a CIDR prefix or address: %v", e, err)
			}
			out = append(out, p.Masked())
			continue
		}
		a, err := netip.ParseAddr(s)
		if err != nil {
			return nil, fmt.Errorf("tether: allowed_peers entry %q is not a CIDR prefix or address: %v", e, err)
		}
		a = a.Unmap()
		out = append(out, netip.PrefixFrom(a, a.BitLen()))
	}
	return out, nil
}

// peerAllowed reports whether the TCP peer in remoteAddr ("host:port", as net/http sets
// Request.RemoteAddr) lies inside one of the prefixes. An address that does not parse is not allowed.
func peerAllowed(prefixes []netip.Prefix, remoteAddr string) (netip.Addr, bool) {
	ap, err := netip.ParseAddrPort(remoteAddr)
	if err != nil {
		return netip.Addr{}, false
	}
	a := ap.Addr().WithZone("").Unmap()
	for _, p := range prefixes {
		if p.Contains(a) {
			return a, true
		}
	}
	return a, false
}

// allowPeers refuses, before any identity, auth or scope handling, every request whose TCP peer
// (Request.RemoteAddr, never a header) lies outside the prefixes: 403 peer_not_allowed, with one
// log line naming the peer and path. No prefixes: next unchanged (no restriction).
func allowPeers(prefixes []netip.Prefix, logger *slog.Logger, next http.Handler) http.Handler {
	if len(prefixes) == 0 {
		return next
	}
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		addr, ok := peerAllowed(prefixes, r.RemoteAddr)
		if ok {
			next.ServeHTTP(w, r)
			return
		}
		peer := "unparsed"
		if addr.IsValid() {
			peer = addr.String()
		}
		logger.Warn("tether: peer not allowed", "peer", peer, "path", r.URL.Path)
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusForbidden)
		_ = json.NewEncoder(w).Encode(map[string]string{"code": "peer_not_allowed", "message": "this address is not in tether.allowed_peers"})
	})
}
