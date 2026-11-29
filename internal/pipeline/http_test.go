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
	req.Header.Set("Last-Event-ID", strconv.FormatUint(cursor, 10))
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
		if strings.HasPrefix(line, "data:") && !strings.Contains(line, `"type":"hello"`) {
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

func TestSSEHelloDoesNotAcknowledgeBacklogAndRetentionGap(t *testing.T) {
	p := processor(t)
	ctx := context.Background()
	first := decide(RulesClassifier{}, DefaultBundle(), Input{Text: "one"}, "s", "r", "one", nil)
	second := decide(RulesClassifier{}, DefaultBundle(), Input{Text: "two"}, "s", "r", "two", nil)
	if e := p.Store.Save(ctx, first); e != nil {
		t.Fatal(e)
	}
	page, e := p.Store.Page(ctx, Query{})
	if e != nil {
		t.Fatal(e)
	}
	if e = p.Store.Save(ctx, second); e != nil {
		t.Fatal(e)
	}
	mux := http.NewServeMux()
	p.Register(mux)
	server := httptest.NewServer(mux)
	defer server.Close()
	read := func(after uint64) ([]string, []string) {
		t.Helper()
		ctx, cancel := context.WithTimeout(ctx, 3*time.Second)
		defer cancel()
		req, _ := http.NewRequestWithContext(ctx, "GET", server.URL+"/events?after="+strconv.FormatUint(after, 10), nil)
		res, e := http.DefaultClient.Do(req)
		if e != nil {
			t.Fatal(e)
		}
		defer func() { _ = res.Body.Close() }()
		scan := bufio.NewScanner(res.Body)
		ids, data := []string{}, []string{}
		for scan.Scan() {
			line := scan.Text()
			if strings.HasPrefix(line, "id:") {
				ids = append(ids, line)
			}
			if strings.HasPrefix(line, "data:") {
				data = append(data, line)
				if strings.Contains(line, second.ID) {
					break
				}
			}
		}
		if scan.Err() != nil {
			t.Fatal(scan.Err())
		}
		return ids, data
	}
	ids, data := read(page.Head)
	if len(ids) != 1 || len(data) != 2 || !strings.Contains(data[0], `"type":"hello"`) || strings.Contains(data[1], first.ID) {
		t.Fatal(ids, data)
	}
	if _, e = p.Store.db.Exec(`DELETE FROM pipeline_events WHERE seq<=?`, page.Head); e != nil {
		t.Fatal(e)
	}
	ids, data = read(0)
	if len(data) != 3 || !strings.Contains(data[1], `"reason":"retention"`) || !strings.Contains(data[2], second.ID) {
		t.Fatal(ids, data)
	}
}
