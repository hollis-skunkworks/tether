package host

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	chat "github.com/hollis-labs/libs/agent/chat"
	"github.com/hollis-labs/libs/agent/chat/memstore"
	streamhub "github.com/hollis-labs/libs/ui/ui-go/streamhub"
)

func TestHeldCardIDs(t *testing.T) {
	batch := `{"jsonrpc":"2.0","id":1,"result":{"content":[{"type":"text","text":"{\"ids\":[\"cd_1\",\"cd_2\"],\"status\":\"held\"}"}]}}`
	if got := heldCardIDs([]byte(batch)); strings.Join(got, ",") != "cd_1,cd_2" {
		t.Fatalf("batch: %v", got)
	}
	one := `{"result":{"content":[{"type":"text","text":"{\"id\":\"cd_3\",\"status\":\"held\"}"}]}}`
	if got := heldCardIDs([]byte(one)); strings.Join(got, ",") != "cd_3" {
		t.Fatalf("one: %v", got)
	}
	answered := `{"result":{"content":[{"type":"text","text":"{\"id\":\"cd_4\",\"status\":\"submitted\"}"}]}}`
	if got := heldCardIDs([]byte(answered)); got != nil {
		t.Fatalf("an answered card is not held: %v", got)
	}
}

// A held card answered late is submitted to its session as a turn and marked delivered; a
// dismissed one is dropped; one still waiting stays.
func TestDeliverAnswers(t *testing.T) {
	var mu sync.Mutex
	delivered := []string{}
	surface := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.Method == "POST" && strings.HasSuffix(r.URL.Path, "/delivered"):
			mu.Lock()
			delivered = append(delivered, strings.Split(r.URL.Path, "/")[3])
			mu.Unlock()
			_, _ = w.Write([]byte(`{"marked":true}`))
		case r.URL.Path == "/api/cards/cd_ans":
			_, _ = w.Write([]byte(`{"id":"cd_ans","kind":"choice","title":"Hadron","status":"submitted","late":true,
				"payload":{"question":"Keep?","options":[{"id":"y","label":"Yes, include it"}]},
				"outcome":{"status":"submitted","answers":[{"questionId":"choice","value":"y","note":"for now"}]}}`))
		case r.URL.Path == "/api/cards/cd_wait":
			_, _ = w.Write([]byte(`{"id":"cd_wait","kind":"choice","status":"abandoned"}`))
		case r.URL.Path == "/api/cards/cd_gone":
			_, _ = w.Write([]byte(`{"id":"cd_gone","kind":"choice","status":"canceled","late":true}`))
		default:
			http.NotFound(w, r)
		}
	}))
	defer surface.Close()

	h := testHost(t)
	h.cfg.SurfaceMCP = surface.URL + "/mcp"
	svc, err := chat.NewService(chat.Config{Agents: h.Agents, Log: streamhub.NewMemoryLog(), Control: memstore.NewControl()})
	if err != nil {
		t.Fatal(err)
	}
	h.svc = svc // without the poll loop: the test drives it
	st, err := h.OpenSession(context.Background(), "designer")
	if err != nil {
		t.Fatal(err)
	}
	s := h.session(st.ID)
	s.holdCards([]string{"cd_ans", "cd_wait", "cd_gone", "cd_ans"})

	h.deliverAnswers(context.Background())

	mu.Lock()
	got := strings.Join(delivered, ",")
	mu.Unlock()
	if got != "cd_ans" {
		t.Fatalf("delivered = %q", got)
	}
	if held := strings.Join(s.record().HeldCards, ","); held != "cd_wait" {
		t.Fatalf("held after = %q, want cd_wait", held)
	}
	deadline := time.Now().Add(3 * time.Second)
	for s.status().State == StateRunning && time.Now().Before(deadline) {
		time.Sleep(20 * time.Millisecond)
	}
}

func TestAnswersText(t *testing.T) {
	c := surfaceCard{ID: "cd_1", Kind: "choice", Title: "Hadron",
		Payload: []byte(`{"options":[{"id":"y","label":"Yes"}]}`)}
	c.Outcome = &struct {
		Data    json.RawMessage `json:"data"`
		Answers []struct {
			QuestionID string `json:"questionId"`
			Value      any    `json:"value"`
			Note       string `json:"note"`
		} `json:"answers"`
		Decisions []struct {
			ItemID string `json:"itemId"`
			Action string `json:"action"`
			Note   string `json:"note"`
		} `json:"decisions"`
	}{}
	c.Outcome.Answers = append(c.Outcome.Answers, struct {
		QuestionID string `json:"questionId"`
		Value      any    `json:"value"`
		Note       string `json:"note"`
	}{QuestionID: "choice", Value: "y", Note: "for now"})
	txt := answersText([]surfaceCard{c})
	if !strings.Contains(txt, "### Hadron (choice, id cd_1)") || !strings.Contains(txt, "- Yes (y): for now") {
		t.Fatalf("text = %q", txt)
	}
}
