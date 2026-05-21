package main

import (
	"testing"
)

func TestPairComparison(t *testing.T) {
	p1 := Pair{Time: 10, ID: 1}
	p2 := Pair{Time: 10, ID: 2}
	p3 := Pair{Time: 11, ID: 0}

	// Lexicographical ordering checks
	if !p1.Less(p2) {
		t.Errorf("Expected %v < %v", p1, p2)
	}
	if p2.Less(p1) {
		t.Errorf("Expected %v >= %v", p2, p1)
	}
	if !p2.Less(p3) {
		t.Errorf("Expected %v < %v", p2, p3)
	}
	if p3.Less(p2) {
		t.Errorf("Expected %v >= %v", p3, p2)
	}

	// Equality checks
	if !p1.Equal(Pair{Time: 10, ID: 1}) {
		t.Errorf("Expected equality for matching fields")
	}
	if p1.Equal(p2) {
		t.Errorf("Expected unequal pairs to not be Equal")
	}
}

func TestPriorityQueue(t *testing.T) {
	pq := NewPriorityQueue()

	msg1 := NewAmcastMsg(2, Message{MID: Pair{Time: 1, ID: 1}})
	msg2 := NewAmcastMsg(2, Message{MID: Pair{Time: 2, ID: 1}})
	msg3 := NewAmcastMsg(2, Message{MID: Pair{Time: 3, ID: 1}})

	pq.Push(msg2, Pair{Time: 20, ID: 2})
	pq.Push(msg1, Pair{Time: 10, ID: 1})
	pq.Push(msg3, Pair{Time: 20, ID: 1}) // Same time, lower ID

	if pq.Size() != 3 {
		t.Errorf("Expected size 3, got %d", pq.Size())
	}

	// Lowest priority should be msg1 (Time 10, ID 1)
	p := pq.LowestPriority()
	if p == nil || p.Time != 10 || p.ID != 1 {
		t.Errorf("Expected lowest priority (10, 1), got %v", p)
	}

	peek := pq.Peek()
	if peek != msg1 {
		t.Errorf("Expected peek to return msg1")
	}

	pop1 := pq.Pop()
	if pop1 != msg1 {
		t.Errorf("Expected first pop to be msg1")
	}

	// Next pop should be msg3 (Time 20, ID 1) since 1 < 2 for ID
	pop2 := pq.Pop()
	if pop2 != msg3 {
		t.Errorf("Expected second pop to be msg3, got message with MID %v", pop2.Msg.MID)
	}

	// Test Remove operation
	pq.Push(msg1, Pair{Time: 5, ID: 1})
	removed := pq.Remove(msg1)
	if !removed {
		t.Errorf("Expected Remove to return true")
	}

	peekAfterRemove := pq.Peek()
	if peekAfterRemove != msg2 {
		t.Errorf("Expected peek to return msg2 after removing msg1")
	}
}

// todo check these.

func TestSpeculativeClockAdvancement(t *testing.T) {
	net := NewNetwork(3, 3)
	p := net.processes[1] // follower process in group 0
	p.Clock = 10

	cmd := AcceptPayload{
		MID:    Pair{Time: 1, ID: 101},
		Grp:    0,
		Ballot: Pair{Time: 1, ID: 0},
		LTS:    Pair{Time: 25, ID: 0}, // Proposals time 25
		Msg: Message{
			MID:        Pair{Time: 1, ID: 101},
			DestGroups: []int32{0},
		},
	}

	// Handle the ACCEPT message
	p.handleAccept(0, cmd)

	// Verify clock speculatively advanced to 25
	if p.Clock < 25 {
		t.Errorf("Expected clock to advance to at least 25, got %d", p.Clock)
	}
}

func TestQuorumAckTransition(t *testing.T) {
	net := NewNetwork(3, 3)
	p := net.processes[0] // group leader of group 0

	// Setup a message in proposed state
	msg := Message{
		MID:        Pair{Time: 1, ID: 101},
		DestGroups: []int32{0},
		Value:      Payload{Len: 5, Val: "test"},
	}
	p.handleMulticast(101, msg)

	m := p.Messages[msg.MID]
	if m == nil {
		t.Fatalf("Expected message to be registered in leader state")
	}

	// Verify message is in PROPOSED phase
	if m.Phase != PROPOSED {
		t.Errorf("Expected phase to be PROPOSED, got %s", m.Phase)
	}

	// Send accept ack from process 0 (itself)
	ack1 := AcceptAckPayload{
		MID:    msg.MID,
		Grp:    0,
		Ballot: []Pair{p.Ballot, p.Ballot, p.Ballot},
		GTS:    m.LTS[0],
	}
	p.handleAcceptAck(0, ack1)

	// 3 processes per group -> quorum size is 2. 1 ack is not enough to commit!
	if m.Phase == COMMITTED {
		t.Errorf("Expected message not to be COMMITTED with only 1 ack")
	}

	// Send accept ack from process 1 (follower)
	ack2 := AcceptAckPayload{
		MID:    msg.MID,
		Grp:    0,
		Ballot: []Pair{p.Ballot, p.Ballot, p.Ballot},
		GTS:    m.LTS[0],
	}
	p.handleAcceptAck(1, ack2)

	// Now with 2 acks (quorum of group 0 reached), the message must transition to COMMITTED!
	if m.Phase != COMMITTED {
		t.Errorf("Expected message to transition to COMMITTED after reaching quorum, got %s", m.Phase)
	}
}

func TestDeliveryOrderingSafetyBarrier(t *testing.T) {
	net := NewNetwork(3, 3)
	p := net.processes[0] // leader of group 0

	// 1. Propose msg2 (MID Time=2) with LTS 15
	msg2 := Message{
		MID:        Pair{Time: 2, ID: 101},
		DestGroups: []int32{0},
		Value:      Payload{Len: 5, Val: "Tx2"},
	}
	p.handleMulticast(101, msg2)
	m2 := p.Messages[msg2.MID]
	m2.LTS[0] = Pair{Time: 15, ID: 0} // manually force LTS to 15 for barrier testing
	p.PendingLTS.Remove(m2)
	p.PendingLTS.Push(m2, m2.LTS[0]) // push with adjusted timestamp

	// 2. Commit msg1 (MID Time=1) with GTS 20
	msg1 := Message{
		MID:        Pair{Time: 1, ID: 101},
		DestGroups: []int32{0},
		Value:      Payload{Len: 5, Val: "Tx1"},
	}
	p.handleMulticast(101, msg1)
	m1 := p.Messages[msg1.MID]
	m1.GTS = Pair{Time: 20, ID: 0}
	m1.LTS[0] = Pair{Time: 20, ID: 0}

	// Move msg1 to committed state manually
	m1.Phase = COMMITTED
	p.PendingLTS.Remove(m1)
	p.CommittedGTS.Push(m1, m1.GTS)

	// Trigger ack delivery loop for msg1
	ack1 := AcceptAckPayload{
		MID:    msg1.MID,
		Grp:    0,
		Ballot: []Pair{p.Ballot, p.Ballot, p.Ballot},
		GTS:    m1.GTS,
	}

	p.handleAcceptAck(0, ack1)
	p.handleAcceptAck(1, ack1)

	// Verify msg1 is NOT delivered yet because msg2 is still in PendingLTS with LTS 15 (< GTS 20)
	if m1.Delivered {
		t.Errorf("Expected msg1 NOT to be delivered due to safety barrier (msg2 pending with lower LTS)")
	}

	// Now, let's commit msg2 (quorum acks)
	ack2 := AcceptAckPayload{
		MID:    msg2.MID,
		Grp:    0,
		Ballot: []Pair{p.Ballot, p.Ballot, p.Ballot},
		GTS:    m2.LTS[0],
	}
	p.handleAcceptAck(0, ack2)
	p.handleAcceptAck(1, ack2)

	// Once msg2 is committed, both msg2 and msg1 should deliver in order!
	if !m2.Delivered {
		t.Errorf("Expected msg2 to be delivered once committed")
	}
	if !m1.Delivered {
		t.Errorf("Expected msg1 to be delivered once msg2 committed")
	}
}
