package pipeline

import (
	"bufio"
	"context"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"testing"
	"time"
)

func TestDecisionEventsResumeSeparatelyFromChat(t *testing.T) {
	p := processor(t)
	ctx := context.Background()
	first := decide(RulesClassifier{}, DefaultBundle(), Input{Text: "first"}, "s", "r", "m1", nil)
	second := decide(RulesClassifier{}, DefaultBundle(), Input{Text: "second"}, "s", "r", "m2", nil)
	if err := p.Store.Save(ctx, first); err != nil {
		t.Fatal(err)
	}
	rows, err := p.Store.List(ctx, Query{})
	if err != nil {
		t.Fatal(err)
	}
	cursor := rows[0].Sequence
	if err = p.Store.Save(ctx, second); err != nil {
		t.Fatal(err)
	}
	mux := http.NewServeMux()
	p.Register(mux)
	server := httptest.NewServer(mux)
	defer server.Close()
	ctx, cancel := context.WithTimeout(ctx, 3*time.Second)
	defer cancel()
	req, _ := http.NewRequestWithContext(ctx, "GET", server.URL+"/decisions/events", nil)
	req.Header.Set("Last-Event-ID", strconv.FormatInt(cursor, 10))
	res, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = res.Body.Close() }()
	if res.Header.Get("Content-Type") != "text/event-stream" {
		t.Fatal(res.Header)
	}
	scanner := bufio.NewScanner(res.Body)
	found := false
	for scanner.Scan() {
		line := scanner.Text()
		if strings.HasPrefix(line, "data:") {
			if strings.Contains(line, first.ID) {
				t.Fatal("replayed acknowledged decision")
			}
			found = strings.Contains(line, second.ID)
			break
		}
	}
	if !found {
		t.Fatalf("no resumed decision: %v", scanner.Err())
	}
}
