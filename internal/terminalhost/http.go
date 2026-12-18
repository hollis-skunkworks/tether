package terminalhost

import (
	"bufio"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"strconv"

	"github.com/hollis-skunkworks/tether/internal/shim"
)

const (
	maxInputBytes  = 32 << 10
	maxEventFrames = 64
	maxFrameBytes  = 64 << 10
)

var errOffset = errors.New("offset must point to the end of a terminal frame")

func (h *Host) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("POST /terminal/seats/{seat}/sessions", func(w http.ResponseWriter, r *http.Request) {
		status, err := h.launch(r.Context(), r.PathValue("seat"))
		if err != nil {
			writeError(w, err)
			return
		}
		writeJSON(w, http.StatusOK, status)
	})
	mux.HandleFunc("GET /terminal/sessions/{id}", func(w http.ResponseWriter, r *http.Request) {
		status, err := h.sessionStatus(r.Context(), r.PathValue("id"))
		if err != nil {
			writeError(w, err)
			return
		}
		writeJSON(w, http.StatusOK, status)
	})
	mux.HandleFunc("GET /terminal/sessions/{id}/events", func(w http.ResponseWriter, r *http.Request) {
		var offset int64
		if raw := r.URL.Query().Get("offset"); raw != "" {
			var err error
			offset, err = strconv.ParseInt(raw, 10, 64)
			if err != nil || offset < 0 {
				writeError(w, errOffset)
				return
			}
		}
		page, err := h.Events(r.PathValue("id"), offset)
		if err != nil {
			writeError(w, err)
			return
		}
		writeJSON(w, http.StatusOK, page)
	})
	mux.HandleFunc("PUT /terminal/sessions/{id}/maintenance", func(w http.ResponseWriter, r *http.Request) {
		var req struct {
			Hold *bool `json:"hold"`
		}
		if !decode(w, r, &req) {
			return
		}
		if req.Hold == nil {
			writeJSON(w, http.StatusBadRequest, map[string]string{"code": "invalid_request", "message": "hold must be true or false"})
			return
		}
		status, err := h.setMaintenance(r.Context(), r.PathValue("id"), *req.Hold)
		if err != nil {
			writeError(w, err)
			return
		}
		writeJSON(w, http.StatusOK, status)
	})
	for _, action := range []string{"input", "resize", "interrupt", "stop"} {
		mux.HandleFunc("POST /terminal/sessions/{id}/"+action, func(w http.ResponseWriter, r *http.Request) {
			frame := shim.TerminalFrame{Terminal: action}
			switch action {
			case "input":
				var req struct {
					Data []byte `json:"data"`
				}
				if !decode(w, r, &req) {
					return
				}
				if len(req.Data) == 0 || len(req.Data) > maxInputBytes {
					writeJSON(w, http.StatusBadRequest, map[string]string{"code": "invalid_request", "message": "data must encode 1 to 32768 bytes in base64"})
					return
				}
				frame.Data = req.Data
			case "resize":
				var req struct {
					Rows uint16 `json:"rows"`
					Cols uint16 `json:"cols"`
				}
				if !decode(w, r, &req) {
					return
				}
				if req.Rows == 0 || req.Cols == 0 {
					writeJSON(w, http.StatusBadRequest, map[string]string{"code": "invalid_request", "message": "rows and cols must be positive"})
					return
				}
				frame.Rows, frame.Cols = req.Rows, req.Cols
			}
			result, err := h.control(r.Context(), r.PathValue("id"), frame)
			if err != nil {
				writeError(w, err)
				return
			}
			if result.Error != "" {
				writeJSON(w, http.StatusBadGateway, result)
				return
			}
			writeJSON(w, http.StatusOK, result)
		})
	}
	return mux
}

// EventPage is one page of terminal journal frames. Pass NextOffset back as
// the next offset (the replay cursor).
type EventPage struct {
	Events     []shim.TerminalFrame `json:"events"`
	NextOffset int64                `json:"next_offset"`
}

// Events reads up to 64 journal frames starting at offset, which must be 0
// or a previous NextOffset.
func (h *Host) Events(id string, offset int64) (EventPage, error) {
	page := EventPage{Events: []shim.TerminalFrame{}, NextOffset: offset}
	if offset < 0 {
		return page, errOffset
	}
	if _, err := h.load(id); err != nil {
		return page, err
	}
	file, err := os.Open(filepath.Join(h.cfg.Root, id, "journal"))
	if errors.Is(err, os.ErrNotExist) && offset == 0 {
		return page, nil
	}
	if err != nil {
		return page, err
	}
	defer func() { _ = file.Close() }()
	info, err := file.Stat()
	if err != nil {
		return page, err
	}
	if offset > info.Size() {
		return page, errOffset
	}
	if offset > 0 {
		var newline [1]byte
		if _, err := file.ReadAt(newline[:], offset-1); err != nil || newline[0] != '\n' {
			return page, errOffset
		}
	}
	data := io.NewSectionReader(file, offset, info.Size()-offset)
	reader := bufio.NewReaderSize(data, maxFrameBytes)
	for range maxEventFrames {
		line, err := reader.ReadSlice('\n')
		if errors.Is(err, io.EOF) {
			// A concurrent write may just be appending this last frame.
			break
		}
		if err != nil {
			return page, err
		}
		var frame shim.TerminalFrame
		if err := json.Unmarshal(line, &frame); err != nil {
			return page, err
		}
		page.Events = append(page.Events, frame)
		page.NextOffset += int64(len(line))
	}
	return page, nil
}

func decode(w http.ResponseWriter, r *http.Request, dst any) bool {
	dec := json.NewDecoder(http.MaxBytesReader(w, r.Body, maxFrameBytes))
	dec.DisallowUnknownFields()
	if err := dec.Decode(dst); err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"code": "invalid_request", "message": err.Error()})
		return false
	}
	if err := dec.Decode(new(any)); !errors.Is(err, io.EOF) {
		writeJSON(w, http.StatusBadRequest, map[string]string{"code": "invalid_request", "message": "expected a single JSON object"})
		return false
	}
	return true
}

func writeError(w http.ResponseWriter, err error) {
	status, code := http.StatusBadGateway, "terminal_error"
	switch {
	case errors.Is(err, errNotFound):
		status, code = http.StatusNotFound, "not_found"
	case errors.Is(err, errOffset), errors.Is(err, ErrInvalid):
		status, code = http.StatusBadRequest, "invalid_request"
	case errors.Is(err, ErrAdmission):
		status, code = http.StatusTooManyRequests, "admission_refused"
	case errors.Is(err, errMaintenance):
		status, code = http.StatusConflict, "maintenance_hold"
	case errors.Is(err, errConflict):
		status, code = http.StatusConflict, "conflict"
	}
	writeJSON(w, status, map[string]string{"code": code, "message": err.Error()})
}

func writeJSON(w http.ResponseWriter, status int, value any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(value)
}
