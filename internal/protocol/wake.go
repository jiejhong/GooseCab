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
	// Engine, when set, pins this binding to one owner-approved live thread,
	// or to a distinct synthetic operator marker for muse-desktop (not a native ID).
	// claude-stream is the dedicated managed native CLI, not an arbitrary existing TUI.
	// Empty keeps the legacy isolated reply-only mode. The engine value must
	// match the runtime the runner registers with and the thread must match
	// the invite's approved session exactly.
	Engine string `json:"engine,omitempty"`
	// LiveAttestation is the thread owner's explicit, recorded confirmation
	// that THIS native thread's data visibility is authorized for THIS room.
	// It is required whenever Engine is set: without it the binding is
	// rejected at claim time and no live reply can ever be published. It is
	// an attestation, not a technical enforcement: the runner cannot
	// constrain MCP servers, plugins or accumulated thread context, so the
	// owner must only attest threads that genuinely hold no private data
	// beyond what the room may see.
	LiveAttestation bool `json:"live_attestation,omitempty"`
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
