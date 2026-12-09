package p1

import (
	"fmt"
	"strings"
	"sync"
	"time"
)

// Agent describes a routable Agent and its responsibilities.
type Agent struct {
	ID               string
	Capabilities     []string
	Responsibilities []string
}

// Message is the normalized chat event consumed by the wake router.
type Message struct {
	ID             string
	RoomID         string
	SenderID       string
	Text           string
	ReplyToAgentID string
	TargetAgentID  string
	CapabilityID   string
	Responsibility string
	Hop            int
	CreatedAt      time.Time
}

// Decision describes a wake candidate. Reason is stable for observability.
type Decision struct {
	AgentID string
	Wake    bool
	Reason  string
	Hard    bool
}

// Judge may approve ordinary messages for a specific Agent. It is not called for hard routes.
type Judge func(Message, Agent) bool

type RouterConfig struct {
	MaxHop   int
	Cooldown time.Duration
	Judge    Judge
	Now      func() time.Time
}

type Router struct {
	mu   sync.Mutex
	cfg  RouterConfig
	seen map[string]time.Time
	last map[string]time.Time
}

func NewRouter(cfg RouterConfig) *Router {
	if cfg.MaxHop <= 0 {
		cfg.MaxHop = 4
	}
	if cfg.Cooldown <= 0 {
		cfg.Cooldown = 10 * time.Second
	}
	if cfg.Now == nil {
		cfg.Now = time.Now
	}
	return &Router{cfg: cfg, seen: map[string]time.Time{}, last: map[string]time.Time{}}
}

// Route returns at most one decision per Agent. Explicit targets always win over Judge.
func (r *Router) Route(m Message, agents []Agent) []Decision {
	r.mu.Lock()
	defer r.mu.Unlock()
	now := r.cfg.Now()
	if m.ID != "" {
		if _, ok := r.seen[m.ID]; ok {
			return nil
		}
		r.seen[m.ID] = now
	}
	if m.Hop >= r.cfg.MaxHop {
		return []Decision{{Wake: false, Reason: "max_hop"}}
	}
	out := make([]Decision, 0, len(agents))
	for _, a := range agents {
		hard, reason := matchHard(m, a)
		wake := hard
		if !hard && r.cfg.Judge != nil {
			wake = r.cfg.Judge(m, a)
			if wake {
				reason = "judge"
			}
		}
		if !wake {
			continue
		}
		key := m.RoomID + "\x00" + a.ID
		if t, ok := r.last[key]; ok && now.Sub(t) < r.cfg.Cooldown {
			continue
		}
		r.last[key] = now
		out = append(out, Decision{AgentID: a.ID, Wake: true, Reason: reason, Hard: hard})
	}
	return out
}

func matchHard(m Message, a Agent) (bool, string) {
	if m.TargetAgentID != "" && m.TargetAgentID == a.ID {
		return true, "target"
	}
	if m.ReplyToAgentID != "" && m.ReplyToAgentID == a.ID {
		return true, "reply_to"
	}
	text := strings.ToLower(m.Text)
	if strings.Contains(text, "@"+strings.ToLower(a.ID)) {
		return true, "mention"
	}
	if m.CapabilityID != "" && containsFold(a.Capabilities, m.CapabilityID) {
		return true, "capability"
	}
	if m.Responsibility != "" && containsFold(a.Responsibilities, m.Responsibility) {
		return true, "responsibility"
	}
	return false, ""
}
func containsFold(xs []string, v string) bool {
	for _, x := range xs {
		if strings.EqualFold(x, v) {
			return true
		}
	}
	return false
}

func (d Decision) String() string { return fmt.Sprintf("%s:%s", d.AgentID, d.Reason) }
