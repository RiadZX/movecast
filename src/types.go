package main

import (
	"container/heap"
	"fmt"
	"sync"

	orderedmap "github.com/wk8/go-ordered-map/v2"
)

// Pair represents a lexicographical tuple (Time, ID)
type Pair struct {
	Time uint32
	ID   int32
}

// DefaultPair represents a null/unassigned pair
var DefaultPair = Pair{Time: 0, ID: -1}

func (p Pair) Less(other Pair) bool {
	if p.Time != other.Time {
		return p.Time < other.Time
	}
	return p.ID < other.ID
}

func (p Pair) LessOrEqual(other Pair) bool {
	return p.Less(other) || p.Equal(other)
}

func (p Pair) Equal(other Pair) bool {
	return p.Time == other.Time && p.ID == other.ID
}

func (p Pair) String() string {
	return fmt.Sprintf("(%d, %d)", p.Time, p.ID)
}

// Payload represents message data
type Payload struct {
	Val string
}

type ObjectType int

const (
	NORMAL_OBJECT ObjectType = iota
	ANCHOR_OBJECT
)

func (t ObjectType) String() string {
	switch t {
	case NORMAL_OBJECT:
		return "NORMAL"
	case ANCHOR_OBJECT:
		return "ANCHOR"
	default:
		return "UNKNOWN"
	}
}

type MsgStatus int

const (
	NORMAL MsgStatus = iota
	NOOP
)

func (s MsgStatus) String() string {
	switch s {
	case NORMAL:
		return "NORMAL"
	case NOOP:
		return "NOOP"
	default:
		return "UNKNOWN"
	}
}

// DBObject represents a physical database object record (physical state storage)
type DBObject struct {
	ID   string
	Data string
	Type ObjectType
}

func NewDBObject(id string, data string, objType ObjectType) *DBObject {
	return &DBObject{
		ID:   id,
		Data: data,
		Type: objType,
	}
}

// ObjectRegistry maps object IDs to their current owning shard (location pointers only)
type ObjectRegistry struct {
	mu     sync.RWMutex
	Owners *orderedmap.OrderedMap[string, int32]
	Types  *orderedmap.OrderedMap[string, ObjectType]
}

func NewObjectRegistry() *ObjectRegistry {
	return &ObjectRegistry{
		Owners: orderedmap.New[string, int32](),
		Types:  orderedmap.New[string, ObjectType](),
	}
}

func (r *ObjectRegistry) GetOwner(obj string) int32 {
	r.mu.RLock()
	defer r.mu.RUnlock()
	owner, exists := r.Owners.Get(obj)
	if !exists {
		return -1
	}
	return owner
}

func (r *ObjectRegistry) GetType(obj string) ObjectType {
	r.mu.RLock()
	defer r.mu.RUnlock()
	t, exists := r.Types.Get(obj)
	if !exists {
		return NORMAL_OBJECT
	}
	return t
}

func (r *ObjectRegistry) UpdateOwner(obj string, newGroup int32) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.Owners.Set(obj, newGroup)
}

func (r *ObjectRegistry) Register(obj string, owner int32, objType ObjectType) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.Owners.Set(obj, owner)
	r.Types.Set(obj, objType)
}

// FrozenObject tracks an object's frozen status, target migration destination, and freezing clock
type FrozenObject struct {
	ObjectID   string
	DestShard  int32
	FreezeTime uint32
}

// MigrateKey uniquely tracks a specific object migration session to prevent duplicate multicasts
type MigrateKey struct {
	ObjectID   string
	FreezeTime uint32
}

// ShardScheduler constants
const (
	CROSS_SHARD_PENALTY = 2
	INTRA_SHARD_PENALTY = 1
	WINDOW_SIZE         = 100
)

// SlidingWindow is a fixed-capacity circular buffer for tracking recent costs
type SlidingWindow struct {
	data     []int
	head     int
	size     int
	capacity int
}

func NewSlidingWindow(capacity int) *SlidingWindow {
	return &SlidingWindow{
		data:     make([]int, capacity),
		head:     0,
		size:     0,
		capacity: capacity,
	}
}

// Push adds a value to the window and returns the evicted value (0 if window was not full)
func (sw *SlidingWindow) Push(val int) int {
	evicted := 0
	if sw.size == sw.capacity {
		// Window is full — the slot at head holds the oldest value
		evicted = sw.data[sw.head]
	} else {
		sw.size++
	}
	sw.data[sw.head] = val
	sw.head = (sw.head + 1) % sw.capacity
	return evicted
}

func (sw *SlidingWindow) Len() int {
	return sw.size
}

// Message is the atomic multicast transaction payload
type Message struct {
	MID        Pair
	DestGroups []int32
	Value      Payload

	// Movecast Additions:
	Objects     []string  // Objects accessed by this transaction
	IsMigrate   bool      // True if this is an internal leader-initiated migration transaction
	MigrateObj  string    // Object ID being migrated
	MigrateData *DBObject // The actual physical DBObject record carried in this message
	SrcGroup    int32     // Source group of migration
	DstGroup    int32     // Destination group of migration

	UsePreferredShard bool
	PreferredShard    int32
}

// Group represents a cluster of processes under a single group ID
type Group struct {
	ID      int32
	Leader  int32
	Members []int32
}

// Phase is the local state of a message's consensus
type Phase int

const (
	START Phase = iota
	PROPOSED
	ACCEPTED
	COMMITTED
)

func (p Phase) String() string {
	switch p {
	case START:
		return "START"
	case PROPOSED:
		return "PROPOSED"
	case ACCEPTED:
		return "ACCEPTED"
	case COMMITTED:
		return "COMMITTED"
	default:
		return "UNKNOWN"
	}
}

// CmdType is the message protocol type
type CmdType int

const (
	MULTICAST CmdType = iota
	ACCEPT
	ACCEPT_ACK
	DELIVER
	CLIENT_ERROR
	RETRY
)

func (c CmdType) String() string {
	switch c {
	case MULTICAST:
		return "MULTICAST"
	case ACCEPT:
		return "ACCEPT"
	case ACCEPT_ACK:
		return "ACCEPT_ACK"
	case DELIVER:
		return "DELIVER"
	case CLIENT_ERROR:
		return "CLIENT_ERROR"
	case RETRY:
		return "RETRY"
	default:
		return "UNKNOWN"
	}
}

// Envelope encapsulates command network envelopes
type Envelope struct {
	SenderID int32
	CmdType  CmdType

	Multicast   Message
	Accept      AcceptPayload
	AcceptAck   AcceptAckPayload
	Deliver     DeliverPayload
	ClientError ClientErrorPayload
}

type AcceptPayload struct {
	MID    Pair
	Grp    int32
	Ballot Pair
	LTS    Pair
	Msg    Message

	// Movecast Additions:
	MsgStatus MsgStatus
	Freezed   map[string]FrozenObject // Frozen objects map synchronized by the leader
}

type AcceptAckPayload struct {
	MID    Pair
	Grp    int32
	Ballot []Pair
	GTS    Pair

	// Movecast Additions:
	MsgStatus MsgStatus
}

type DeliverPayload struct {
	MID    Pair
	Ballot Pair
	LTS    Pair
	GTS    Pair

	// Movecast Additions:
	MsgStatus MsgStatus
}

type ClientErrorPayload struct {
	MID    Pair
	Reason string
}

// AmcastMsg tracks local consensus state of a multicast message
type AmcastMsg struct {
	Phase     Phase
	LBallot   []Pair
	LTS       []Pair
	GTS       Pair
	Delivered bool
	Msg       Message

	// Movecast Additions:
	MsgStatus MsgStatus

	// Accept counters
	AcceptTotalCount uint32
	AcceptGroupCount []uint32
	AcceptMaxLTS     Pair

	// AcceptAck counters
	GroupsCount         uint32
	AcceptAckTotalCount uint32
	AcceptAckGroupReady []uint32
	AcceptAckGroupCount []uint32
	AcceptAckCounts     map[int32]bool
}

func NewAmcastMsg(groupsCount uint32, msg Message) *AmcastMsg {
	lBallot := make([]Pair, groupsCount)
	for i := range lBallot {
		lBallot[i] = DefaultPair
	}
	m := &AmcastMsg{
		Phase:               START,
		LBallot:             lBallot,
		LTS:                 make([]Pair, groupsCount),
		GTS:                 DefaultPair,
		Delivered:           false,
		Msg:                 msg,
		MsgStatus:           NORMAL, // Default status
		AcceptGroupCount:    make([]uint32, groupsCount),
		AcceptMaxLTS:        DefaultPair,
		GroupsCount:         groupsCount,
		AcceptAckGroupReady: make([]uint32, groupsCount),
		AcceptAckGroupCount: make([]uint32, groupsCount),
		AcceptAckCounts:     make(map[int32]bool),
	}
	return m
}

// Priority Queue implementation for AmcastMsg based on Pair priority
type PQItem struct {
	Value    *AmcastMsg
	Priority Pair
	Index    int
}

type pqImpl []*PQItem

func (pq *pqImpl) Len() int           { return len(*pq) }
func (pq *pqImpl) Less(i, j int) bool { return (*pq)[i].Priority.Less((*pq)[j].Priority) }
func (pq *pqImpl) Swap(i, j int) {
	(*pq)[i], (*pq)[j] = (*pq)[j], (*pq)[i]
	(*pq)[i].Index = i
	(*pq)[j].Index = j
}
func (pq *pqImpl) Push(x interface{}) {
	n := len(*pq)
	item := x.(*PQItem)
	item.Index = n
	*pq = append(*pq, item)
}
func (pq *pqImpl) Pop() interface{} {
	old := *pq
	n := len(old)
	item := old[n-1]
	old[n-1] = nil
	item.Index = -1
	*pq = old[0 : n-1]
	return item
}

type PriorityQueue struct {
	impl pqImpl
}

func NewPriorityQueue() *PriorityQueue {
	pq := &PriorityQueue{impl: make(pqImpl, 0)}
	heap.Init(&pq.impl)
	return pq
}

func (pq *PriorityQueue) Size() int {
	return len(pq.impl)
}

func (pq *PriorityQueue) Push(val *AmcastMsg, pri Pair) {
	item := &PQItem{
		Value:    val,
		Priority: pri,
	}
	heap.Push(&pq.impl, item)
}

func (pq *PriorityQueue) Peek() *AmcastMsg {
	if len(pq.impl) == 0 {
		return nil
	}
	return pq.impl[0].Value
}

func (pq *PriorityQueue) Pop() *AmcastMsg {
	if len(pq.impl) == 0 {
		return nil
	}
	item := heap.Pop(&pq.impl).(*PQItem)
	return item.Value
}

func (pq *PriorityQueue) LowestPriority() *Pair {
	if len(pq.impl) == 0 {
		return nil
	}
	return &pq.impl[0].Priority
}

func (pq *PriorityQueue) Remove(val *AmcastMsg) bool {
	for i, item := range pq.impl {
		if item.Value == val {
			heap.Remove(&pq.impl, i)
			return true
		}
	}
	return false
}
