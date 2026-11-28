package host

import (
	"io"
	"log/slog"
	"path/filepath"
	"slices"
	"testing"
	"time"

	chatstream "github.com/hollis-labs/libs/ui/ui-go/chatstream"
	"github.com/hollis-skunkworks/seat-host/internal/pipeline"
)

func BenchmarkPipelinePush(b *testing.B) {
	for _, mode := range []string{"off", "shadow"} {
		b.Run(mode, func(b *testing.B) {
			p, err := pipeline.New(filepath.Join(b.TempDir(), "pipeline.db"), slog.New(slog.NewTextHandler(io.Discard, nil)))
			if err != nil {
				b.Fatal(err)
			}
			defer func() { _ = p.Close() }()
			tr := newTurn(nil, nil, "", "bench", "", "")
			if mode == "shadow" {
				tr.pipeline = p.Start("seat", "session", "bench", true)
			}
			tr.push([]chatstream.Event{{Verb: chatstream.VerbMessageStart, MessageID: "m", Role: "assistant"}, {Verb: chatstream.VerbPartStart, PartID: "p", Kind: "text"}})
			ev := []chatstream.Event{{Verb: chatstream.VerbPartDelta, PartID: "p", Text: "A representative assistant text chunk."}}
			samples := make([]int64, 0)
			b.ResetTimer()
			for b.Loop() {
				start := time.Now()
				tr.push(ev)
				samples = append(samples, time.Since(start).Nanoseconds())
				tr.q = tr.q[:0]
			}
			b.StopTimer()
			tr.pipeline.Finish()
			tr.pipeline.Stats()
			slices.Sort(samples)
			if len(samples) > 0 {
				b.ReportMetric(float64(samples[(len(samples)-1)*95/100]), "p95-ns")
			}
		})
	}
}
