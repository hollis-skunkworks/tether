package pipeline

import (
	"context"
	"testing"

	wire "github.com/hollis-labs/libs/agent/pipeline"
	"github.com/hollis-labs/libs/agent/pipeline/pipelinetest"
)

type backend struct{ *Processor }

func (b backend) CurrentPolicy(context.Context) (wire.PolicyBundle, error) {
	return wire.PolicyBundle(b.Policy()), nil
}
func (b backend) Observe(ctx context.Context, d wire.Decision) (wire.Decision, bool, error) {
	return b.Store.Observe(ctx, d)
}
func (b backend) Decisions(ctx context.Context) (wire.Decisions, error) {
	return b.Store.Page(ctx, Query{})
}
func (b backend) Events(ctx context.Context, after uint64) ([]wire.Event, error) {
	return b.Store.Events(ctx, after)
}
func (b backend) RecordFeedback(ctx context.Context, id string, r wire.FeedbackRequest) (wire.Feedback, error) {
	return b.Store.RecordFeedback(ctx, id, r)
}
func (b backend) RetainEventsFrom(ctx context.Context, seq uint64) error {
	_, e := b.Store.db.ExecContext(ctx, `DELETE FROM pipeline_events WHERE seq<?`, seq)
	return e
}
func TestSharedContract(t *testing.T) {
	pipelinetest.Run(t, func(t *testing.T) pipelinetest.Backend { return backend{processor(t)} })
}
