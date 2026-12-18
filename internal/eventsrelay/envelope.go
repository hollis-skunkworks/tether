package eventsrelay

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/hollis-skunkworks/tether/internal/lifecycle"
)

// Catalog kinds this relay publishes (Shared Events contract data at shared-services 4dfc0fa).
const (
	KindStateChanged = "session.state_changed" // category state, payload urn:hollis-labs:events:state_changed@1
	KindCompacted    = "session.compacted"     // category activity, payload urn:hollis-labs:events:session_compacted@1
)

const (
	schemaStateChanged = "urn:hollis-labs:events:state_changed@1"
	schemaCompacted    = "urn:hollis-labs:events:session_compacted@1"
	maxSummary         = 200
	maxLastStatus      = 512
)

// EventID is the envelope id of journal entry seq of epoch on host: "evt_" and 32 lowercase hex
// of SHA-256 over the three. It is the same on every retry and after a restart, so the service
// answers "duplicate" for an event it already holds. A new journal epoch gives new ids.
func EventID(host, epoch string, seq uint64) string {
	sum := sha256.Sum256([]byte("tether.lifecycle\x00" + host + "\x00" + epoch + "\x00" + strconv.FormatUint(seq, 10)))
	return "evt_" + hex.EncodeToString(sum[:16])
}

// envelope is the runtimeevents v1.1 envelope as this relay fills it. Field order is fixed and
// every value derives from the journal entry and the config, so a retry sends the same bytes.
type envelope struct {
	SchemaVersion string            `json:"schema_version"`
	ID            string            `json:"id"`
	Kind          string            `json:"kind"`
	Time          time.Time         `json:"time"`
	App           string            `json:"app"`
	SessionID     string            `json:"session_id"`
	Sequence      uint64            `json:"sequence"`
	Source        source            `json:"source"`
	Subject       string            `json:"subject"`
	ContentType   string            `json:"content_type"`
	Payload       any               `json:"payload"`
	Summary       string            `json:"summary,omitempty"`
	Scope         map[string]string `json:"scope,omitempty"`
	Corr          *corr             `json:"corr,omitempty"`
	Class         class             `json:"class"`
}

type source struct {
	Channel    string `json:"channel"`
	Confidence string `json:"confidence"`
}

type corr struct {
	CorrelationID string `json:"correlation_id"`
}

type class struct {
	Category      string `json:"category"`
	Severity      string `json:"severity"`
	Visibility    string `json:"visibility"`
	PayloadSchema string `json:"payload_schema"`
}

type entity struct {
	Type string `json:"type"`
	ID   string `json:"id"`
}

type trigger struct {
	Kind string `json:"kind"`
	Ref  string `json:"ref,omitempty"`
}

type journalRef struct {
	Host  string `json:"host"`
	Epoch string `json:"epoch"`
	Seq   uint64 `json:"seq"`
}

// facts are the Tether fields both payloads carry (state_changed@1 and session_compacted@1
// allow unknown fields).
type facts struct {
	Lifecycle   string     `json:"lifecycle"`
	Seat        string     `json:"seat,omitempty"`
	LaunchID    string     `json:"launch_id,omitempty"`
	Incarnation time.Time  `json:"incarnation,omitzero"`
	ExitCode    *int       `json:"exit_code,omitempty"`
	Signal      string     `json:"signal,omitempty"`
	LastStatus  string     `json:"last_status,omitempty"`
	Journal     journalRef `json:"journal"`
}

type statePayload struct {
	Entity  entity  `json:"entity"`
	To      string  `json:"to"`
	Trigger trigger `json:"trigger"`
	Reason  string  `json:"reason,omitempty"`
	facts
}

type compactedPayload struct {
	Source string `json:"source"`
	Reason string `json:"reason,omitempty"`
	facts
}

// mapKind gives the catalog kind and, for session.state_changed, the target state.
func mapKind(e lifecycle.Event) (kind, to string) {
	switch e.Kind {
	case lifecycle.Opened:
		return KindStateChanged, "opened"
	case lifecycle.Started, lifecycle.Reattached:
		return KindStateChanged, "running"
	case lifecycle.Exited:
		return KindStateChanged, "exited"
	case lifecycle.Closed:
		return KindStateChanged, "closed"
	case lifecycle.Detached:
		return KindStateChanged, "detached"
	case lifecycle.Checkpoint:
		if e.Reason == "" || e.Reason == lifecycle.ReasonCompaction {
			return KindCompacted, ""
		}
		return KindStateChanged, "checkpoint"
	}
	// a lifecycle kind added later: still a session state fact, never dropped
	return KindStateChanged, strings.TrimPrefix(string(e.Kind), "session.")
}

func triggerOf(e lifecycle.Event) trigger {
	switch {
	case e.Actor == "owner":
		return trigger{Kind: "human"}
	case e.Actor != "" && e.Actor != "system":
		return trigger{Kind: "system", Ref: e.Actor}
	case e.Kind == lifecycle.Exited && e.Reason == lifecycle.ReasonExit:
		return trigger{Kind: "agent"}
	}
	return trigger{Kind: "system"}
}

func severityOf(e lifecycle.Event) string {
	if e.Kind == lifecycle.Exited {
		switch e.Reason {
		case lifecycle.ReasonCrash, lifecycle.ReasonKill, lifecycle.ReasonExpired, lifecycle.ReasonSupervisor:
			return "warning"
		}
	}
	return "info"
}

// Envelope builds the runtimeevents v1.1 envelope for one journal entry. TranscriptRef is not
// published (a restricted pointer stays on the host), and of Context only the scope and
// correlation dimensions are.
func Envelope(app, host, epoch string, en lifecycle.Entry) ([]byte, error) {
	e := en.Event
	kind, to := mapKind(e)
	at := e.At
	if at.IsZero() {
		at = en.RecordedAt
	}
	f := facts{Lifecycle: string(e.Kind), Seat: e.Seat, LaunchID: e.LaunchID, Incarnation: e.Incarnation.UTC(),
		ExitCode: e.ExitCode, Signal: e.Signal, LastStatus: clip(oneLine(e.LastStatus), maxLastStatus),
		Journal: journalRef{Host: host, Epoch: epoch, Seq: en.Seq}}
	reason := e.Reason
	if reason == "" {
		reason = strings.TrimPrefix(string(e.Kind), "session.")
	}
	env := envelope{SchemaVersion: "1", ID: EventID(host, epoch, en.Seq), Kind: kind, Time: at.UTC(), App: app,
		SessionID: e.Session, Sequence: en.Seq, Source: source{Channel: "lifecycle", Confidence: "exact"},
		Subject: "msg://session/tether/" + e.Session, ContentType: "application/json",
		Summary: summary(e), Scope: scopeOf(e),
		Class: class{Category: "state", Severity: severityOf(e), Visibility: "environment", PayloadSchema: schemaStateChanged}}
	if kind == KindCompacted {
		env.Payload = compactedPayload{Source: "compact", Reason: e.Reason, facts: f}
		env.Class.Category, env.Class.PayloadSchema = "activity", schemaCompacted
	} else {
		env.Payload = statePayload{Entity: entity{Type: "session", ID: e.Session}, To: to, Trigger: triggerOf(e), Reason: reason, facts: f}
	}
	if c := e.Context["correlation_id"]; c != "" {
		env.Corr = &corr{CorrelationID: c}
	}
	return json.Marshal(env)
}

func scopeOf(e lifecycle.Event) map[string]string {
	s := map[string]string{}
	launch := e.LaunchID
	if launch == "" {
		launch = e.Context["launch_id"]
	}
	if launch != "" {
		s["launch_id"] = launch
	}
	if v := e.Context["workstream_id"]; v != "" {
		s["workstream_id"] = v
	}
	if v := e.Context["job"]; v != "" {
		s["task_id"] = v
	}
	if len(s) == 0 {
		return nil
	}
	return s
}

func summary(e lifecycle.Event) string {
	_, to := mapKind(e)
	what := to
	if e.Kind == lifecycle.Checkpoint && to == "" {
		what = "compacted"
	}
	s := "session " + e.Session
	if e.Seat != "" {
		s += " (" + e.Seat + ")"
	}
	s += " " + what
	if e.Reason != "" && e.Reason != what {
		s += ": " + e.Reason
	}
	if e.ExitCode != nil {
		s += ", exit " + strconv.Itoa(*e.ExitCode)
	}
	if e.Signal != "" {
		s += ", signal " + e.Signal
	}
	return clip(oneLine(s), maxSummary)
}

func oneLine(s string) string {
	return strings.Join(strings.FieldsFunc(s, func(r rune) bool { return r == '\n' || r == '\r' }), " ")
}

// clip cuts s to at most n runes.
func clip(s string, n int) string {
	if utf8.RuneCountInString(s) <= n {
		return s
	}
	r := []rune(s)
	return string(r[:n])
}
