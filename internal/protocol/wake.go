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

// RunnerBinding names an operator-authorized recipient and local logical target.
type RunnerBinding struct {
	Worker string `json:"worker"`
	Target string `json:"target"`
}

type RunnerRequest struct {
	Binding RunnerBinding `json:"binding"`
	Agent   string        `json:"agent"`
	Action  string        `json:"action"`
	Owner   string        `json:"owner"`
	Session string        `json:"session,omitempty"`
	WakeID  string        `json:"wake_id,omitempty"`
	Attempt int           `json:"attempt,omitempty"`
	TurnID  string        `json:"turn_id,omitempty"`
	Text    string        `json:"text,omitempty"`
}

type RunnerJob struct {
	ID      string `json:"wake_id"`
	Event   Event  `json:"event"`
	State   string `json:"state"`
	Attempt int    `json:"attempt"`
	TurnID  string `json:"turn_id,omitempty"`
}

type RunnerStatus struct {
	Delivery string `json:"delivery"`
	State    string `json:"state,omitempty"`
	WakeID   string `json:"wake_id,omitempty"`
	Attempt  int    `json:"attempt,omitempty"`
	TurnID   string `json:"turn_id,omitempty"`
	ReplyID  string `json:"reply_event_id,omitempty"`
}
