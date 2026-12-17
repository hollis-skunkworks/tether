package host

import (
	"context"
	"errors"
	"testing"
	"time"

	chat "github.com/hollis-labs/libs/agent/chat"
)

// The host marks a session idle when the ACP turn ends, a moment before the chat service releases the
// run slot. A non-queued send in that window used to get run_active although status said idle (the
// C3c flake in the launch contract test: about 1 in 8 under -race here). It must now be accepted.
func TestNonQueuedSendWhenStatusLooksIdleIsNeverSpuriouslyBusy(t *testing.T) {
	h, _ := lifecycleHost(t)
	st, err := h.OpenSessionWith(context.Background(), "skills", LaunchOpts{LaunchID: "launch-busywin"})
	if err != nil {
		t.Fatal(err)
	}
	s := h.session(st.ID)
	for i := 0; i < 100 && s.status().StartedAt == nil; i++ {
		time.Sleep(20 * time.Millisecond)
	}
	send := func(text string) error {
		_, err := h.SendToSeatOpts(context.Background(), "skills", SendOpts{Text: text, Session: st.ID, Queue: false})
		return err
	}
	spurious := 0
	for i := 0; i < 250; i++ {
		// the previous probe's turn may still be running: that is a genuine busy, so wait for it
		var err error
		for k := 0; k < 400; k++ {
			if err = send("hi"); !errors.Is(err, chat.ErrBusy) {
				break
			}
			time.Sleep(5 * time.Millisecond)
		}
		if err != nil {
			t.Fatalf("send %d: %v", i, err)
		}
		for k := 0; k < 5000; k++ { // until status looks idle
			x := s.status()
			if x.State == StateIdle && x.ActiveRun == "" && len(x.Queue) == 0 {
				break
			}
			time.Sleep(50 * time.Microsecond)
		}
		if err := send("probe"); errors.Is(err, chat.ErrBusy) {
			spurious++
		} else if err != nil {
			t.Fatalf("probe %d: %v", i, err)
		}
	}
	for i := 0; i < 300 && (s.status().ActiveRun != "" || len(s.status().Queue) != 0); i++ {
		time.Sleep(10 * time.Millisecond)
	}
	time.Sleep(200 * time.Millisecond) // let the last turn's telemetry land before the temp dir goes
	if spurious != 0 {
		t.Fatalf("status said idle but the next non-queued send was refused busy %d times of 250", spurious)
	}
}
