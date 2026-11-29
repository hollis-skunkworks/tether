package pipeline

import (
	"slices"
	"time"

	wire "github.com/hollis-labs/libs/agent/pipeline"
	"github.com/hollis-skunkworks/seat-host/internal/pipelineeval"
)

type Bundle wire.PolicyBundle
type ClassRule = wire.ClassRule
type Input = pipelineeval.Input
type Classification = pipelineeval.Classification
type RulesClassifier = pipelineeval.RulesClassifier
type OutputClassifier = pipelineeval.OutputClassifier

// Revision zero is the local bootstrap, never an accepted Surface revision.
func DefaultBundle() Bundle {
	s := wire.ContextSnapshot{Why: "default", Sources: []wire.SnapshotSource{}, Slots: []string{}, Clues: []string{}, ToolsOnly: []string{}}
	s.ID, _ = wire.SnapshotID(s)
	b := Bundle{Schema: wire.PolicySchema, Writer: "seat-host/bootstrap", CreatedAt: time.Now().UTC(), Mode: "shadow", Facets: map[string]wire.FacetPolicy{"kind": {Gate: "shadow", Threshold: .8}, "urgency": {Gate: "shadow", Threshold: .8}}, Floor: wire.SafetyFloor(), OwnerRules: []wire.ClassRule{}, Scopes: []wire.ScopedSnapshot{{Scope: wire.Scope{Kind: "default"}, Snapshot: s}}}
	b.Digest, _ = wire.Digest(wire.PolicyBundle(b))
	return b
}
func (b Bundle) Validate() error { return wire.PolicyBundle(b).Validate() }
func (b Bundle) Resolve(seat, session string, now time.Time) wire.ScopedSnapshot {
	return wire.ResolveScope(wire.PolicyBundle(b), seat, session, now)
}
func (b Bundle) Allows(name string) bool { return b.AllowsAt(name, "", "", time.Now()) }
func (b Bundle) AllowsAt(name, seat, session string, now time.Time) bool {
	return b.Resolve(seat, session, now).Snapshot.AllowsTool(name, b.Floor)
}
func Floor(name string) bool { return slices.Contains(wire.SafetyFloor(), name) }
