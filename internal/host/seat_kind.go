package host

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
