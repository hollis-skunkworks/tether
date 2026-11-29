# Changelog

## Unreleased

- Seat messaging between seat hosts (experimental POC): `send_to_seat` to `seat@instance`, with
  `-instance`, a peer-only listener `-peer-addr` (`GET /peer/seats`, `POST /peer/messages`) and a static,
  mutual peer list in `<root>/data/peers.json` with one token file per direction. Same statuses as local
  sends; new refusal reasons `unknown_peer`, `peer_not_allowed`, `peer_unreachable`, `peer_rejected`.
  Idempotent retries across hosts, hop limit and `reply_to` across hosts, peers' seats in `list_seats`.
  Without `-instance` nothing changes. New package `internal/federation`.
- Federation hardening: inbound messages are capped per peer instance (`peer_per_hour` 30,
  `peer_per_day` 120 in `messaging.json`; `rate_limited`); a `to` of `@instance` is refused
  `unknown_seat` without contacting the peer; a token used more than once anywhere in `peers.json` (any
  peer, any role; the same file twice counts) fails at start; `list_seats` gains `peers` (instance, reachable, reason `not_allowed` or
  `unreachable`) and an unavailable peer logs a warning; `GET /messages?seat=x@<own instance>`
  matches the local seat.
- Federation delivery is at most once within a replay window (`replay_hours`, default 24): the
  receiver keeps every peer message's key record (refused ones included) for W + 1 h, regardless of
  `retain_days`, `refused_hours` and the 500 refused cap, except that refused keyed records are
  capped at 5000 per peer (this cannot cause a duplicate delivery: a refused message was never
  delivered), and answers replays from it; the sender never sends a key after W and settles it `unknown` or `refused
  peer_unreachable`. A peer message the receiver cannot save is answered `503 not_saved` (not
  accepted, not delivered) and retried by the sender with the same key.

## v0.1.0 — 2026-11-29

First tagged seat-host release, including the existing ACP seat lifecycle, shim recovery,
chat/approval endpoints, queue and reliability controls, seat naming and usage telemetry.

The shadow pipeline now implements `agent/pipeline v0.1.0`:

- Immutable deterministic decisions, partial-output semantics and explicit coverage gaps.
- A durable shared event sequence, paginated reads and resumable SSE with retention gaps.
- Idempotent log-only feedback with server-derived identity and time.
- Surface-assigned policy revisions, writer adoption, canonical digests and scope expiry.
- Exact tool restrictions with a mandatory safety floor and honest enforcement status.
- Historical replay using verified original chat text, with bound candidate/report digests.
- Transactional migration preserving legacy evidence and restrictions. Legacy glob policies
  require conversion to reviewed exact names before upgrade; migrated writers require adoption.

Deployment requires a coordinated Surface client upgrade. Recovered chat run IDs remain
unobservable at the host tap with chat v0.3.1; ambiguous recovered identities produce gaps
or unavailable replay input. No live fleet enforcement or observation-window claim is made.
