package main

import (
	"container/heap"
	"fmt"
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
	Len uint32
	Val string
}

// Message is the atomic multicast transaction payload
type Message struct {
	MID        Pair
	DestGroups []int32
	Value      Payload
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
}

type AcceptAckPayload struct {
	MID    Pair
	Grp    int32
	Ballot []Pair
	GTS    Pair
}

type DeliverPayload struct {
	MID    Pair
	Ballot Pair
	LTS    Pair
	GTS    Pair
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
	// similarly to the C implemntation, we initialize the arrays with size groupsCount
	// this doesnt mean we will be using all of them, but this is simply for indexing purposes
	// for example if we have 10 groups, and only groups 1 and 5 participate
	// this would allow us to index using [1] and [5]. rather than using a map or lookup in the array.
	// this follows the c implementation.
	m := &AmcastMsg{
		Phase:               START,
		LBallot:             make([]Pair, groupsCount),
		LTS:                 make([]Pair, groupsCount),
		GTS:                 DefaultPair,
		Delivered:           false,
		Msg:                 msg,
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
