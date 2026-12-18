package host

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/hollis-skunkworks/tether/internal/seats"
)

// A turn writes its run record from its own goroutine after it ends. Once Shutdown has returned nothing
// may be written under Root (a test's TempDir cleanup raced exactly that: "telemetry: directory not empty").
func TestNoTelemetryAfterShutdown(t *testing.T) {
	h := testHost(t)
	h.Shutdown()
	h.writeRun(Record{ID: "late"}, seats.Seat{}, nil, &turn{})
	ents, _ := os.ReadDir(filepath.Join(h.cfg.Root, "telemetry"))
	if len(ents) != 0 {
		t.Fatalf("telemetry written after Shutdown: %d files", len(ents))
	}
}
