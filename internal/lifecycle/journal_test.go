package lifecycle

import (
	"context"
	"testing"
)

func TestJournalSinceFilterAndMissed(t *testing.T) {
	j := NewJournal(3, "e1")
	for _, s := range []string{"a", "b", "a", "b", "a"} {
		_ = j.Handle(context.Background(), Event{Kind: Exited, Session: s})
	}
	out, last, missed := j.Since(0, 10, nil)
	if len(out) != 3 || out[0].Seq != 3 || last != 5 || !missed {
		t.Fatalf("ring: %v last %d missed %v", out, last, missed)
	}
	out, last, missed = j.Since(3, 10, func(e Event) bool { return e.Session == "a" })
	if len(out) != 1 || out[0].Seq != 5 || last != 5 || missed {
		t.Fatalf("since: %v %d %v", out, last, missed)
	}
	if out, last, _ = j.Since(5, 10, nil); len(out) != 0 || last != 5 {
		t.Fatalf("empty: %v %d", out, last)
	}
}
