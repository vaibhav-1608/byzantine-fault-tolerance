package pbft

import (
	"crypto/ed25519"
	"fmt"
	"pbft/store"
	"sync"
	"time"
)

type Node struct {
	ID       int
	NodeAddrs []string

	PrivateKey ed25519.PrivateKey
	PublicKey  ed25519.PublicKey
	PublicKeys map[int]ed25519.PublicKey

	View     int
	IsLeader bool
	SeqNum   int

	PrePrepareLog map[int]PrePrepareMsg
	PrepareLog    map[int]map[int]PrepareMsg
	CommitLog     map[int]CommitMsg
	ExecutedLog   map[int]bool
	SeqTimestamps map[int]time.Time

	ViewChangeLog   map[int]map[int]ViewChangeMsg
	NewViewLog      []NewViewMsg
	TimerExpired    bool
	ViewChangeTimer *time.Timer
	NewViewTimer    *time.Timer
	InViewChange    bool
	LastHeartbeat   time.Time

	PendingRequests map[string]chan ClientReply
	LastReplies     map[string]ClientReply
	ExecutedReqIDs  map[string]bool

	IsByzantine   bool
	AttackConfigs []AttackConfig
	Crashed       bool

	DB *store.Datastore

	mu sync.Mutex

	QuitCh chan struct{}

	EventLog map[int][]string
}

func NewNode(id int, addrs []string, db *store.Datastore) (*Node, error) {
	keyPair, err := GenerateKeyPair()
	if err != nil {
		return nil, fmt.Errorf("failed to generate keys for node %d: %v", id, err)
	}

	isLeader := (id == 1)

	node := &Node{
		ID:        id,
		NodeAddrs: addrs,

		PrivateKey: keyPair.PrivateKey,
		PublicKey:  keyPair.PublicKey,
		PublicKeys: make(map[int]ed25519.PublicKey),

		View:     1,
		IsLeader: isLeader,
		SeqNum:   0,

		PrePrepareLog: make(map[int]PrePrepareMsg),
		PrepareLog:    make(map[int]map[int]PrepareMsg),
		CommitLog:     make(map[int]CommitMsg),
		ExecutedLog:   make(map[int]bool),
		SeqTimestamps: make(map[int]time.Time),

		ViewChangeLog:   make(map[int]map[int]ViewChangeMsg),
		NewViewLog:      make([]NewViewMsg, 0),
		TimerExpired:    false,
		ViewChangeTimer: nil,
		LastHeartbeat:   time.Now(),

		PendingRequests: make(map[string]chan ClientReply),
		LastReplies:     make(map[string]ClientReply),
		ExecutedReqIDs:  make(map[string]bool),

		IsByzantine:   false,
		AttackConfigs: nil,
		Crashed:       false,

		DB: db,

		QuitCh: make(chan struct{}),

		EventLog: make(map[int][]string),
	}

	return node, nil
}

func (n *Node) SetPublicKey(nodeID int, pubKey ed25519.PublicKey) {
	n.mu.Lock()
	defer n.mu.Unlock()
	n.PublicKeys[nodeID] = pubKey
}

func (n *Node) GetLeader(view int) int {
	return ((view - 1) % 7) + 1
}

func (n *Node) UpdateLeaderStatus() {
	n.IsLeader = (n.ID == n.GetLeader(n.View))
}

func (n *Node) ConfigureByzantine(attacks []AttackConfig) {
	n.mu.Lock()
	defer n.mu.Unlock()

	n.IsByzantine = true
	n.AttackConfigs = attacks

	for _, attack := range attacks {
		if attack.Type == AttackCrash {
			n.Crashed = true
			break
		}
	}
}

func (n *Node) HasAttack(attackType AttackType) bool {
	for _, attack := range n.AttackConfigs {
		if attack.Type == attackType {
			return true
		}
	}
	return false
}

func (n *Node) GetAttack(attackType AttackType) *AttackConfig {
	for i := range n.AttackConfigs {
		if n.AttackConfigs[i].Type == attackType {
			return &n.AttackConfigs[i]
		}
	}
	return nil
}

func (n *Node) FlushState() error {
	n.mu.Lock()

	n.View = 1
	n.IsLeader = (n.ID == 1)
	n.SeqNum = 0

	n.PrePrepareLog = make(map[int]PrePrepareMsg)
	n.PrepareLog = make(map[int]map[int]PrepareMsg)
	n.CommitLog = make(map[int]CommitMsg)
	n.ExecutedLog = make(map[int]bool)
	n.SeqTimestamps = make(map[int]time.Time)
	n.ViewChangeLog = make(map[int]map[int]ViewChangeMsg)
	n.NewViewLog = make([]NewViewMsg, 0)

	n.TimerExpired = false
	n.InViewChange = false
	n.LastHeartbeat = time.Now()
	if n.ViewChangeTimer != nil {
		n.ViewChangeTimer.Stop()
		n.ViewChangeTimer = nil
	}
	if n.NewViewTimer != nil {
		n.NewViewTimer.Stop()
		n.NewViewTimer = nil
	}

	n.PendingRequests = make(map[string]chan ClientReply)
	n.LastReplies = make(map[string]ClientReply)
	n.ExecutedReqIDs = make(map[string]bool)

	n.EventLog = make(map[int][]string)

	n.IsByzantine = false
	n.AttackConfigs = nil
	n.Crashed = false

	n.mu.Unlock()

	if err := n.DB.ResetDB(); err != nil {
		return fmt.Errorf("failed to reset database: %v", err)
	}

	n.StartViewChangeTimer()

	return nil
}

func (n *Node) QuorumSize() int {
	return 5
}

func (n *Node) f() int {
	return 2
}
