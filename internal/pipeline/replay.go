package pipeline

import (
	"net/http"

	wire "github.com/hollis-labs/libs/agent/pipeline"
	"github.com/hollis-skunkworks/seat-host/internal/pipelineeval"
)

func (p *Processor) replay(w http.ResponseWriter, r *http.Request) {
	var req wire.ReplayRequest
	if e := decode(w, r, &req); e != nil {
		apiError(w, e)
		return
	}
	if req.Limit == 0 {
		req.Limit = 200
	}
	if e := req.Validate(); e != nil {
		apiError(w, e)
		return
	}
	base, e := p.Store.Base(r.Context(), req.Base)
	if e != nil {
		apiError(w, e)
		return
	}
	rows, e := p.Store.List(r.Context(), Query{Limit: req.Limit})
	if e != nil {
		apiError(w, e)
		return
	}
	inputs := make([]pipelineeval.ReplayInput, 0, len(rows))
	for _, d := range rows {
		input := pipelineeval.ReplayInput{Decision: d.Decision, Unavailable: true}
		input.Feedback, e = p.Store.feedback(r.Context(), d.ID)
		if e != nil {
			apiError(w, e)
			return
		}
		if d.Subject.Kind == "message" && p.TextReader != nil {
			input.Text, e = p.TextReader(r.Context(), d.ConversationID, d.MessageID, d.RunID)
			input.Unavailable = e != nil
		}
		inputs = append(inputs, input)
	}
	report, e := pipelineeval.Replay(wire.PolicyBundle(base), req, inputs)
	if e != nil {
		apiError(w, e)
		return
	}
	report.ID = id("rpl_")
	e = p.Store.SaveReplay(r.Context(), report, rows)
	if e != nil {
		apiError(w, e)
		return
	}
	respond(w, 200, report)
}
