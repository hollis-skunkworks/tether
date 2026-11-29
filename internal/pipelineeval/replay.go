package pipelineeval

import (
	"slices"
	"sort"

	wire "github.com/hollis-labs/libs/agent/pipeline"
)

type ReplayInput struct {
	Decision    wire.Decision
	Feedback    []wire.Feedback
	Text        string
	Unavailable bool
}

func summary(d wire.Decision) wire.ReplayOutcome {
	r := wire.ReplayOutcome{Action: d.WouldDo.Action, Confidence: d.Confidence}
	for _, f := range d.Classified {
		if f.Facet == "kind" {
			r.Kind = f.Label
		}
		if f.Facet == "urgency" {
			r.Urgency = f.Label
		}
	}
	return r
}
func agrees(d, original wire.Decision, f wire.Feedback) bool {
	a, b := summary(d), summary(original)
	c := f.Corrected
	has := c.Kind != "" || c.Urgency != "" || c.Action != "" || c.Transform != "" || c.Topic != ""
	if !has {
		return f.Verdict == "right" && a == b
	}
	return (c.Kind == "" || c.Kind == a.Kind) && (c.Urgency == "" || c.Urgency == a.Urgency) && (c.Action == "" || c.Action == a.Action) && (c.Transform == "" || c.Transform == d.WouldDo.Transform) && (c.Topic == "" || c.Topic == d.WouldDo.Topic)
}
func Replay(base wire.PolicyBundle, request wire.ReplayRequest, inputs []ReplayInput) (wire.ReplayReport, error) {
	out := wire.ReplayReport{Schema: wire.ReplaySchema, Base: request.Base, Decider: Basis, Window: wire.ReplayWindow{Requested: request.Limit, NotReplayable: []wire.ReplayOmission{}}, Outcomes: wire.ReplayOutcomes{Transitions: []wire.Transition{}}, Confidence: wire.ReplayConfidence{Kind: "heuristic_rule_confidence"}, Sample: []wire.ReplaySample{}}
	if e := request.Validate(); e != nil {
		return out, e
	}
	if request.Base.Revision != base.Revision || request.Base.Digest != base.Digest {
		return out, &wire.Error{Schema: wire.ErrorSchema, Code: "digest_mismatch", Message: "replay base does not match loaded bundle"}
	}
	after, e := wire.ApplyPatch(base, request.Ops)
	if e != nil {
		return out, e
	}
	out.CandidateDigest, e = wire.CandidateDigest(request.Base, request.Ops)
	if e != nil {
		return out, e
	}
	out.AfterDigest = after.Digest
	omitted := map[string]int{}
	transitions := map[[2]string]int{}
	for _, input := range inputs {
		d := input.Decision
		out.Window.Considered++
		if out.Window.FromSequence == 0 || d.Sequence < out.Window.FromSequence {
			out.Window.FromSequence = d.Sequence
		}
		out.Window.ToSequence = max(out.Window.ToSequence, d.Sequence)
		reason := ""
		if d.Subject.Kind != "message" || input.Unavailable {
			reason = "text_unavailable"
		} else if TextHash(input.Text) != d.Output.SHA256 {
			reason = "text_mismatch"
		}
		if reason != "" {
			omitted[reason]++
			continue
		}
		s := Subject{Seat: d.Seat, Session: d.Session, Conversation: d.ConversationID, Message: d.MessageID, Subject: d.Subject, Parts: d.PartIDs, Completeness: d.Completeness, ObservedAt: d.ObservedAt, RequiredRevision: d.Context.RequiredRevision}
		if d.RunID != nil {
			s.Run = *d.RunID
		}
		if d.SourceRunID != nil {
			s.SourceRun = *d.SourceRunID
		}
		in := Input{Seat: d.Seat, Text: input.Text, Hint: d.Output.KindHint, Length: len(input.Text), ToolCalls: d.Output.ToolCalls, OwnerReply: slices.Contains(d.MustSurfaceReasons, "owner_reply")}
		beforeD := Decide(RulesClassifier{}, base, in, s)
		afterD := Decide(RulesClassifier{}, after, in, s)
		before, next := summary(beforeD), summary(afterD)
		out.Window.Replayable++
		if summary(d) != before || d.WouldDo != beforeD.WouldDo {
			out.BaselineDrift.Mismatches++
		}
		changed := before != next || beforeD.WouldDo != afterD.WouldDo
		if changed {
			out.Outcomes.Changed++
			transitions[[2]string{before.Action, next.Action}]++
		} else {
			out.Outcomes.Unchanged++
		}
		if d.ID == request.FocusDecisionID {
			out.Focus = &wire.ReplayFocus{DecisionID: d.ID, Before: before, After: next, Changed: changed}
		}
		verdict := ""
		if len(input.Feedback) > 0 {
			f := input.Feedback[len(input.Feedback)-1]
			verdict = f.Verdict
			a, b := agrees(beforeD, d, f), agrees(afterD, d, f)
			out.FeedbackAgreement.WithFeedback++
			switch {
			case !a && b:
				out.FeedbackAgreement.Fixed++
			case a && !b:
				out.FeedbackAgreement.Broke++
			case a && b:
				out.FeedbackAgreement.StillRight++
			default:
				out.FeedbackAgreement.StillWrong++
			}
		}
		out.Confidence.MeanBefore += before.Confidence
		out.Confidence.MeanAfter += next.Confidence
		if afterD.MustSurface && next.Action != "now" {
			out.MustSurfaceViolations++
		}
		if changed && len(out.Sample) < 20 {
			out.Sample = append(out.Sample, wire.ReplaySample{DecisionID: d.ID, Before: before.Action, After: next.Action, Feedback: verdict})
		}
	}
	keys := []string{}
	for k := range omitted {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	for _, k := range keys {
		out.Window.NotReplayable = append(out.Window.NotReplayable, wire.ReplayOmission{Reason: k, Count: omitted[k]})
	}
	ts := [][2]string{}
	for k := range transitions {
		ts = append(ts, k)
	}
	sort.Slice(ts, func(i, j int) bool {
		if ts[i][0] == ts[j][0] {
			return ts[i][1] < ts[j][1]
		}
		return ts[i][0] < ts[j][0]
	})
	for _, k := range ts {
		out.Outcomes.Transitions = append(out.Outcomes.Transitions, wire.Transition{From: k[0], To: k[1], Count: transitions[k]})
	}
	if n := float64(out.Window.Replayable); n > 0 {
		out.Confidence.MeanBefore /= n
		out.Confidence.MeanAfter /= n
	}
	out.Digest, e = wire.Digest(out)
	return out, e
}
