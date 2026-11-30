package host

import (
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"path/filepath"

	"github.com/hollis-skunkworks/seat-host/internal/org"
)

// The roster's structure and the seats' kinds. The owner's Agency > Division > Cell structure
// (internal/org) is kept in <root>/data/org.json; for now it only scopes what a roster shows.
//
//	GET    /agencies                       {agencies: [{id, name, divisions: [{id, name, members, cells: [{id, name, lead?, members}]}]}]}
//	POST   /agencies                       {name} -> 201 the agency
//	PATCH  /agencies/{id}                  {name} -> the agency
//	DELETE /agencies/{id}                  with its divisions and cells -> 204
//	POST   /agencies/{id}/divisions        {name} -> 201 the division
//	PATCH  /divisions/{id}                 {name?, members?} -> the division
//	DELETE /divisions/{id}                 with its cells -> 204
//	POST   /divisions/{id}/cells           {name} -> 201 the cell
//	PATCH  /cells/{id}                     {name?, lead?, members?} -> the cell
//	DELETE /cells/{id}                     -> 204
//
// Errors are {code, message}: 400 invalid_request (body or field), 400 lead_not_member,
// 404 not_found, 500 org_unavailable (the file could not be read) or error (a write failed).

// SeatWithKind is a seat of GET /seats with its kind from launch.json, when it has one.
type SeatWithKind struct {
	SeatView
	Kind string `json:"kind,omitempty"`
}

// seatsWithKind is Seats with each seat's kind.
func (h *Host) seatsWithKind() ([]SeatWithKind, error) {
	views, err := h.Seats()
	if err != nil {
		return nil, err
	}
	kinds := map[string]string{}
	if all, err := h.scan(); err == nil {
		for _, s := range all {
			kinds[s.Seat] = s.Kind
		}
	}
	out := make([]SeatWithKind, len(views))
	for i, v := range views {
		out[i] = SeatWithKind{SeatView: v, Kind: kinds[v.Seat]}
	}
	return out, nil
}

func orgPath(root string) string { return filepath.Join(root, "data", "org.json") }

// orgRoutes serves the structure. The store is opened here, once per handler, from the host's
// data root; a file that cannot be read is left alone and the routes answer 500 until it is fixed
// and the host restarted.
func (h *Host) orgRoutes(mux *http.ServeMux) {
	st, openErr := org.Open(orgPath(h.cfg.Root))
	if openErr != nil {
		h.log.Error("org structure unavailable", "path", orgPath(h.cfg.Root), "err", openErr)
	}
	// with runs fn with the store, or answers 500 when it could not be opened.
	with := func(fn func(w http.ResponseWriter, r *http.Request)) http.HandlerFunc {
		return func(w http.ResponseWriter, r *http.Request) {
			if openErr != nil {
				writeJSON(w, http.StatusInternalServerError, map[string]any{"code": "org_unavailable", "message": openErr.Error()})
				return
			}
			fn(w, r)
		}
	}
	mux.HandleFunc("GET /agencies", with(func(w http.ResponseWriter, r *http.Request) {
		writeJSON(w, 200, map[string]any{"agencies": st.Agencies()})
	}))

	mux.HandleFunc("POST /agencies", with(func(w http.ResponseWriter, r *http.Request) {
		var body struct {
			Name string `json:"name"`
		}
		if !decodeOrg(w, r, &body, "body: {name}") {
			return
		}
		a, err := st.CreateAgency(body.Name)
		orgReply(w, http.StatusCreated, a, err)
	}))
	mux.HandleFunc("PATCH /agencies/{id}", with(func(w http.ResponseWriter, r *http.Request) {
		var body struct {
			Name string `json:"name"`
		}
		if !decodeOrg(w, r, &body, "body: {name}") {
			return
		}
		a, err := st.RenameAgency(r.PathValue("id"), body.Name)
		orgReply(w, 200, a, err)
	}))
	mux.HandleFunc("DELETE /agencies/{id}", with(func(w http.ResponseWriter, r *http.Request) {
		orgReply(w, http.StatusNoContent, nil, st.DeleteAgency(r.PathValue("id")))
	}))

	mux.HandleFunc("POST /agencies/{id}/divisions", with(func(w http.ResponseWriter, r *http.Request) {
		var body struct {
			Name string `json:"name"`
		}
		if !decodeOrg(w, r, &body, "body: {name}") {
			return
		}
		d, err := st.CreateDivision(r.PathValue("id"), body.Name)
		orgReply(w, http.StatusCreated, d, err)
	}))
	mux.HandleFunc("PATCH /divisions/{id}", with(func(w http.ResponseWriter, r *http.Request) {
		var body struct {
			Name    *string   `json:"name"`
			Members *[]string `json:"members"`
		}
		if !decodeOrg(w, r, &body, "body: {name?, members?: [seat ids]}") {
			return
		}
		d, err := st.UpdateDivision(r.PathValue("id"), org.DivisionPatch{Name: body.Name, Members: body.Members})
		orgReply(w, 200, d, err)
	}))
	mux.HandleFunc("DELETE /divisions/{id}", with(func(w http.ResponseWriter, r *http.Request) {
		orgReply(w, http.StatusNoContent, nil, st.DeleteDivision(r.PathValue("id")))
	}))

	mux.HandleFunc("POST /divisions/{id}/cells", with(func(w http.ResponseWriter, r *http.Request) {
		var body struct {
			Name string `json:"name"`
		}
		if !decodeOrg(w, r, &body, "body: {name}") {
			return
		}
		c, err := st.CreateCell(r.PathValue("id"), body.Name)
		orgReply(w, http.StatusCreated, c, err)
	}))
	mux.HandleFunc("PATCH /cells/{id}", with(func(w http.ResponseWriter, r *http.Request) {
		var body struct {
			Name    *string   `json:"name"`
			Lead    *string   `json:"lead"`
			Members *[]string `json:"members"`
		}
		if !decodeOrg(w, r, &body, "body: {name?, lead?, members?: [seat ids]}") {
			return
		}
		c, err := st.UpdateCell(r.PathValue("id"), org.CellPatch{Name: body.Name, Lead: body.Lead, Members: body.Members})
		orgReply(w, 200, c, err)
	}))
	mux.HandleFunc("DELETE /cells/{id}", with(func(w http.ResponseWriter, r *http.Request) {
		orgReply(w, http.StatusNoContent, nil, st.DeleteCell(r.PathValue("id")))
	}))
}

// decodeOrg reads a JSON object body into v, or answers 400 with shape as the message.
func decodeOrg(w http.ResponseWriter, r *http.Request, v any, shape string) bool {
	if err := json.NewDecoder(io.LimitReader(r.Body, 1<<20)).Decode(v); err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]any{"code": "invalid_request", "message": shape})
		return false
	}
	return true
}

// orgReply answers v with status, or the error.
func orgReply(w http.ResponseWriter, status int, v any, err error) {
	switch {
	case errors.Is(err, org.ErrNotFound):
		writeJSON(w, http.StatusNotFound, map[string]any{"code": "not_found", "message": err.Error()})
	case errors.Is(err, org.ErrLeadNotMember):
		writeJSON(w, http.StatusBadRequest, map[string]any{"code": "lead_not_member", "message": err.Error()})
	case errors.Is(err, org.ErrInvalid):
		writeJSON(w, http.StatusBadRequest, map[string]any{"code": "invalid_request", "message": err.Error()})
	case err != nil:
		writeJSON(w, http.StatusInternalServerError, map[string]any{"code": "error", "message": err.Error()})
	case status == http.StatusNoContent:
		w.WriteHeader(status)
	default:
		writeJSON(w, status, v)
	}
}
