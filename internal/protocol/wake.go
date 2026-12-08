package protocol

type WakeMessage struct {
	WakeID      string `json:"wake_id"`
	RoomID      string `json:"room_id,omitempty"`
	EventID     string `json:"event_id,omitempty"`
	TargetAgent string `json:"target_agent,omitempty"`
	Payload     any    `json:"payload,omitempty"`
}

type WakeStatus struct {
	WakeID string `json:"wake_id"`
	Error  string `json:"error,omitempty"`
}
