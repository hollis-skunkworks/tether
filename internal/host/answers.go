package host

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"slices"
	"strings"
	"time"

	chat "github.com/hollis-labs/libs/agent/chat"
)

// Answers to held cards. A seat's card_ask with hold (or a batch) returns at once with status
// "held": the questions wait in the Surface app's Cards window and the agent goes on. The Surface
// app does not hand those answers to an outside agent; the seat host does. It remembers the held
// card ids on the session (Record.HeldCards), polls the app for them, and when the owner has
// answered, submits the answers as one turn on that session's conversation, then marks them
// delivered in the app (POST /api/cards/{id}/delivered). A card dismissed or replaced is dropped.

// answerPoll is how often held cards are checked.
const answerPoll = 3 * time.Second

// heldCardIDs reads deferred cards, including structured timeout/error results.
func heldCardIDs(data []byte) []string {
	var msg struct {
		Result struct {
			IsError bool `json:"isError"`
			Content []struct {
				Text string `json:"text"`
			} `json:"content"`
			Structured json.RawMessage `json:"structuredContent"`
		} `json:"result"`
		Error *struct {
			Data json.RawMessage `json:"data"`
		} `json:"error"`
	}
	if json.Unmarshal(data, &msg) != nil {
		return nil
	}
	var candidates []json.RawMessage
	candidates = append(candidates, msg.Result.Structured)
	for _, c := range msg.Result.Content {
		candidates = append(candidates, json.RawMessage(c.Text))
	}
	failed := msg.Result.IsError || msg.Error != nil
	if msg.Error != nil {
		candidates = append(candidates, msg.Error.Data)
	}
	var ids []string
	for _, raw := range candidates {
		var out struct {
			ID     string   `json:"id"`
			IDs    []string `json:"ids"`
			Status string   `json:"status"`
		}
		if json.Unmarshal(raw, &out) != nil {
			continue
		}
		if out.Status != "held" && out.Status != "abandoned" && out.Status != "expired" && (!failed || out.Status != "") {
			continue
		}
		if out.ID != "" {
			out.IDs = append(out.IDs, out.ID)
		}
		for _, id := range out.IDs {
			if id != "" && !slices.Contains(ids, id) {
				ids = append(ids, id)
			}
		}
	}
	return ids
}

func (s *session) holdCards(ids []string) {
	s.update(func(r *Record) {
		for _, id := range ids {
			if !slices.Contains(r.HeldCards, id) {
				r.HeldCards = append(r.HeldCards, id)
			}
		}
	})
}

func (s *session) dropCards(ids []string) {
	s.update(func(r *Record) {
		r.HeldCards = slices.DeleteFunc(r.HeldCards, func(id string) bool { return slices.Contains(ids, id) })
	})
}

// surfaceCard is what the poll reads of a card.
type surfaceCard struct {
	ID        string          `json:"id"`
	Kind      string          `json:"kind"`
	Title     string          `json:"title"`
	Status    string          `json:"status"`
	Late      bool            `json:"late"`
	Delivered string          `json:"delivered"`
	Payload   json.RawMessage `json:"payload"`
	Outcome   *struct {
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
	} `json:"outcome"`
}

// surfaceMCP is the Surface MCP endpoint a session's calls go to.
func (s *session) surfaceMCP() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return firstNonEmptyStr(s.rec.SurfaceMCP, s.h.cfg.SurfaceMCP)
}

func firstNonEmptyStr(v ...string) string {
	for _, x := range v {
		if x != "" {
			return x
		}
	}
	return ""
}

// surfaceBase is the Surface app a session's cards live in.
func (s *session) surfaceBase() string { return strings.TrimSuffix(s.surfaceMCP(), "/mcp") }

func (h *Host) answerLoop(stop chan struct{}) {
	t := time.NewTicker(answerPoll)
	defer t.Stop()
	for {
		select {
		case <-stop:
			return
		case <-t.C:
			h.deliverAnswers(context.Background())
		}
	}
}

// deliverAnswers checks every session's held cards once.
func (h *Host) deliverAnswers(ctx context.Context) {
	ctx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	h.mu.Lock()
	ss := make([]*session, 0, len(h.sessions))
	for _, s := range h.sessions {
		ss = append(ss, s)
	}
	h.mu.Unlock()
	for _, s := range ss {
		rec := s.record()
		if rec.MaintenanceHold || len(rec.HeldCards) == 0 {
			continue
		}
		if rec.Archived {
			s.dropCards(rec.HeldCards)
			continue
		}
		var ready []surfaceCard
		var gone []string
		for _, id := range rec.HeldCards {
			c, err := h.fetchCard(ctx, s.surfaceBase(), id)
			switch {
			case errors.Is(err, errNoCard):
				gone = append(gone, id)
			case err != nil:
				h.log.Warn("held card not read", "session", rec.ID, "card", id, "err", err)
			case c.Status == "submitted" && c.Late && c.Delivered == "":
				ready = append(ready, c)
			case c.Status == "abandoned" || c.Status == "expired" || c.Status == "":
				// still waiting for the owner
			default:
				gone = append(gone, id) // dismissed, replaced, or already delivered
			}
		}
		if len(gone) > 0 {
			s.dropCards(gone)
		}
		if len(ready) == 0 {
			continue
		}
		if err := h.submitAnswers(ctx, s, ready); err != nil {
			if !errors.Is(err, chat.ErrBusy) {
				h.log.Warn("answers to held cards not delivered; will retry", "session", rec.ID, "err", err)
			}
			continue
		}
		ids := make([]string, 0, len(ready))
		for _, c := range ready {
			ids = append(ids, c.ID)
			h.markDelivered(ctx, s.surfaceBase(), c.ID)
		}
		s.dropCards(ids)
		h.log.Info("answers to held cards delivered", "session", rec.ID, "cards", len(ids))
	}
}

var errNoCard = errors.New("no such card")

func (h *Host) fetchCard(ctx context.Context, base, id string) (surfaceCard, error) {
	var c surfaceCard
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, base+"/api/cards/"+id, nil)
	if err != nil {
		return c, err
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return c, err
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode == http.StatusNotFound {
		return c, errNoCard
	}
	if resp.StatusCode != http.StatusOK {
		b, _ := io.ReadAll(io.LimitReader(resp.Body, 512))
		return c, fmt.Errorf("GET card: %d %s", resp.StatusCode, bytes.TrimSpace(b))
	}
	return c, json.NewDecoder(resp.Body).Decode(&c)
}

func (h *Host) markDelivered(ctx context.Context, base, id string) {
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, base+"/api/cards/"+id+"/delivered", nil)
	if err != nil {
		return
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		h.log.Warn("card not marked delivered", "card", id, "err", err)
		return
	}
	_ = resp.Body.Close()
}

// submitAnswers hands the owner's answers to the session's agent as one turn.
func (h *Host) submitAnswers(ctx context.Context, s *session, cards []surfaceCard) error {
	if h.svc == nil {
		return errors.New("no chat service")
	}
	rec := s.record()
	conv := rec.ConversationID
	if conv == "" {
		v, err := h.svc.EnsureConversation(ctx, rec.ID)
		if err != nil {
			return err
		}
		conv = v.ConversationID
	}
	title := cardTitle(cards[0])
	if len(cards) > 1 {
		title = fmt.Sprintf("Answers to %d cards", len(cards))
	}
	meta, _ := json.Marshal(map[string]any{"auto": true, "errand": "late-answer", "title": title})
	if conv != rec.ConversationID {
		s.update(func(r *Record) { r.ConversationID = conv })
	}
	_, err := s.submitOrQueue(ctx, chat.Turn{Text: answersText(cards), Meta: meta}, true)
	return err
}

func cardTitle(c surfaceCard) string {
	if t := strings.TrimSpace(c.Title); t != "" {
		return t
	}
	var p map[string]any
	_ = json.Unmarshal(c.Payload, &p)
	if q, ok := p["question"].(string); ok && strings.TrimSpace(q) != "" {
		return strings.TrimSpace(q)
	}
	return c.Kind + " card " + c.ID
}

// answersText is the turn: what it is, then each card's answer in readable form.
func answersText(cards []surfaceCard) string {
	var b strings.Builder
	if len(cards) == 1 {
		fmt.Fprintf(&b, "[The owner answered your held card in the Cards window. Act on it if it still matters.]\n")
	} else {
		fmt.Fprintf(&b, "[The owner answered %d of your held cards in the Cards window. Act on them if they still matter.]\n", len(cards))
	}
	for _, c := range cards {
		fmt.Fprintf(&b, "\n### %s (%s, id %s)\n%s\n", cardTitle(c), c.Kind, c.ID, answerLines(c))
	}
	return strings.TrimSpace(b.String())
}

// answerLines writes an outcome compactly, with a choice's option labels.
func answerLines(c surfaceCard) string {
	o := c.Outcome
	if o == nil {
		return "(no answer)"
	}
	var p struct {
		Options []struct {
			ID    string `json:"id"`
			Label string `json:"label"`
		} `json:"options"`
	}
	_ = json.Unmarshal(c.Payload, &p)
	label := func(v any) string {
		s := fmt.Sprint(v)
		for _, opt := range p.Options {
			if opt.ID == s && opt.Label != "" {
				return opt.Label + " (" + s + ")"
			}
		}
		return s
	}
	var lines []string
	if len(o.Data) > 0 && string(o.Data) != "null" {
		lines = append(lines, "Form: "+string(o.Data))
	}
	for _, a := range o.Answers {
		var picked string
		if list, ok := a.Value.([]any); ok {
			parts := make([]string, 0, len(list))
			for _, v := range list {
				parts = append(parts, label(v))
			}
			picked = strings.Join(parts, ", ")
		} else {
			picked = label(a.Value)
		}
		if a.Note != "" {
			picked += ": " + a.Note
		}
		lines = append(lines, "- "+picked)
	}
	for _, d := range o.Decisions {
		line := "- " + d.Action
		if d.ItemID != "" {
			line += " " + d.ItemID
		}
		if d.Note != "" {
			line += ": " + d.Note
		}
		lines = append(lines, line)
	}
	if len(lines) == 0 {
		return "(answered with nothing selected)"
	}
	return strings.Join(lines, "\n")
}
