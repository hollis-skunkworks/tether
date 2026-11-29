package pipeline

import (
	"crypto/rand"
	"encoding/hex"
	"time"

	wire "github.com/hollis-labs/libs/agent/pipeline"
	"github.com/hollis-skunkworks/seat-host/internal/pipelineeval"
)

type Decision = wire.Decision
type Feedback = wire.Feedback
type Denial = wire.Denial

func id(prefix string) string {
	var b [16]byte
	_, _ = rand.Read(b[:])
	return prefix + hex.EncodeToString(b[:])
}
func decide(c OutputClassifier, b Bundle, in Input, session, run, message string, parts []string) Decision {
	if in.Seat == "" {
		in.Seat = "seat"
	}
	if in.Hint == "" {
		in.Hint = "assistant_text"
	}
	return pipelineeval.Decide(c, wire.PolicyBundle(b), in, pipelineeval.Subject{Seat: in.Seat, Session: session, Conversation: session, Run: run, Message: message, Subject: wire.Subject{Kind: "message", Key: message}, Parts: parts, Completeness: "complete", ObservedAt: time.Now().UTC()})
}
