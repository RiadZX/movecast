package main

import (
	"testing"
	"time"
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

	msg1 := NewAmcastMsg(2, Message{MID: Pair{Time: 1, ID: 1}, PreferredShard: 0})
	msg2 := NewAmcastMsg(2, Message{MID: Pair{Time: 2, ID: 1}, PreferredShard: 0})
	msg3 := NewAmcastMsg(2, Message{MID: Pair{Time: 3, ID: 1}, PreferredShard: 0})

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

func TestSpeculativeClockAdvancement(t *testing.T) {
	net := NewNetwork(3, 3, 2)
	p := net.processes[1] // follower process in group 0
	p.Clock = 10

	cmd := AcceptPayload{
		MID:    Pair{Time: 1, ID: 101},
		Grp:    0,
		Ballot: Pair{Time: 1, ID: 0},
		LTS:    Pair{Time: 25, ID: 0}, // Proposals time 25
		Msg: Message{
			MID:            Pair{Time: 1, ID: 101},
			DestGroups:     []int32{0},
			PreferredShard: 0,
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
	net := NewNetwork(3, 3, 2)
	p := net.processes[0] // group leader of group 0

	// Setup a message in proposed state
	msg := Message{
		MID:            Pair{Time: 1, ID: 101},
		DestGroups:     []int32{0},
		Objects:        []string{"g0_obj0"},
		PreferredShard: 0,
		Value:          Payload{Val: "test"},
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
	net := NewNetwork(3, 3, 2)
	p := net.processes[0] // leader of group 0

	// 1. Propose msg2 (MID Time=2) with LTS 15
	msg2 := Message{
		MID:            Pair{Time: 2, ID: 101},
		DestGroups:     []int32{0},
		Objects:        []string{"g0_obj0"},
		PreferredShard: 0,
		Value:          Payload{Val: "Tx2"},
	}
	p.handleMulticast(101, msg2)
	m2 := p.Messages[msg2.MID]
	m2.LTS[0] = Pair{Time: 15, ID: 0} // manually force LTS to 15 for barrier testing
	p.LocalTS.Remove(m2)
	p.LocalTS.Push(m2, m2.LTS[0]) // push with adjusted timestamp

	// 2. Commit msg1 (MID Time=1) with GTS 20
	msg1 := Message{
		MID:            Pair{Time: 1, ID: 101},
		DestGroups:     []int32{0},
		Objects:        []string{"g0_obj1"},
		PreferredShard: 0,
		Value:          Payload{Val: "Tx1"},
	}
	p.handleMulticast(101, msg1)
	m1 := p.Messages[msg1.MID]
	m1.GTS = Pair{Time: 20, ID: 0}
	m1.LTS[0] = Pair{Time: 20, ID: 0}

	// Move msg1 to committed state manually
	m1.Phase = COMMITTED
	p.LocalTS.Remove(m1)
	p.GlobalTS.Push(m1, m1.GTS)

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

func TestObjectFreezingAndNOOP(t *testing.T) {
	net := NewNetwork(3, 3, 2)
	p2 := net.processes[net.groups[2].Leader] // leader of Group 2

	// Verify database starts with initial state ownership
	if net.Registry.GetOwner("g2_obj0") != 2 {
		t.Fatalf("Expected g2_obj0 to initially be owned by Group 2, got %d", net.Registry.GetOwner("g2_obj0"))
	}
	if p2.LocalState["g2_obj0"] == nil {
		t.Fatalf("Expected g2_obj0 physical record to be stored locally in p2")
	}

	// Message touches g1_obj0 (Group 1) and g2_obj0 (Group 2)
	// MainShard policy (lowest dest group index) will resolve MainShard = 1
	// For Group 2 leader, destShard (1) != GroupID (2) -> Should Freeze g2_obj0!
	msg := Message{
		MID:            Pair{Time: 1, ID: 101},
		DestGroups:     []int32{1, 2},
		Objects:        []string{"g1_obj0", "g2_obj0"},
		PreferredShard: 1,
		Value:          Payload{Val: "Txn1"},
	}

	// Pre-seed alignment vector so ShouldMigrate triggers.
	// With the alignment-vector policy: CROSS_SHARD_PENALTY * V[self] < V[others]
	// Setting V[g2_obj0][Group 1] = 10 with V[g2_obj0][Group 2] = 0 satisfies 2*0 < 10.
	p2.AlignmentVector["g2_obj0"] = map[int32]int{1: 10}

	p2.handleMulticast(101, msg)

	// Verify that g2_obj0 is frozen on Group 2's leader
	frozen, isFrozen := p2.FreezedObjects["g2_obj0"]
	if !isFrozen {
		t.Fatalf("Expected g2_obj0 to be frozen")
	}
	if frozen.DestShard != 1 {
		t.Errorf("Expected target DestShard for g2_obj0 to be 1, got %d", frozen.DestShard)
	}

	// Multicast a second transaction touching g2_obj0
	msg2 := Message{
		MID:            Pair{Time: 2, ID: 101},
		DestGroups:     []int32{2},
		Objects:        []string{"g2_obj0"},
		PreferredShard: 2,
		Value:          Payload{Val: "Txn2"},
	}

	p2.handleMulticast(101, msg2)

	m2 := p2.Messages[msg2.MID]
	if m2 == nil {
		t.Fatalf("Expected msg2 to be registered")
	}

	// Verify that the second transaction is converted to a NOOP
	if m2.MsgStatus != NOOP {
		t.Errorf("Expected msg2 to be converted to a NOOP because it targets a frozen object")
	}
}

func TestObjectMigrationCompletion(t *testing.T) {
	net := NewNetwork(3, 3, 2)
	p2 := net.processes[net.groups[2].Leader] // leader of Group 2
	p1 := net.processes[net.groups[1].Leader] // leader of Group 1

	// Setup a transaction triggering a freeze on g2_obj0
	msg := Message{
		MID:            Pair{Time: 1, ID: 101},
		DestGroups:     []int32{1, 2},
		Objects:        []string{"g1_obj0", "g2_obj0"},
		PreferredShard: 1,
		Value:          Payload{Val: "Txn1"},
	}

	// Pre-seed alignment vector so ShouldMigrate triggers on p2 for g2_obj0
	p2.AlignmentVector["g2_obj0"] = map[int32]int{1: 10}

	p2.handleMulticast(101, msg)
	m := p2.Messages[msg.MID]
	if m == nil {
		t.Fatalf("Expected msg to be registered")
	}

	// Replicate accept phase on Group 2 leader
	ackSelf := AcceptAckPayload{
		MID:    msg.MID,
		Grp:    2,
		Ballot: []Pair{DefaultPair, DefaultPair, p2.Ballot},
		GTS:    m.LTS[2],
	}
	p2.handleAcceptAck(p2.ID, ackSelf)
	p2.handleAcceptAck(p2.ID+1, ackSelf) // Quorum reached for Group 2 on leader

	// Replicate accept phase for Group 1 to complete atomic multicast across groups
	m1 := NewAmcastMsg(3, msg)
	m1.LTS[1] = Pair{Time: 2, ID: 1}
	p1.Messages[msg.MID] = m1
	ackG1 := AcceptAckPayload{
		MID:    msg.MID,
		Grp:    1,
		Ballot: []Pair{DefaultPair, p1.Ballot, p2.Ballot},
		GTS:    m1.LTS[1],
	}
	p2.handleAcceptAck(p1.ID, ackG1)
	p2.handleAcceptAck(p1.ID+1, ackG1) // Quorum reached for Group 1 on leader p2

	// Verify that the transaction committed
	if m.Phase != COMMITTED {
		t.Fatalf("Expected msg to be committed, got %s", m.Phase)
	}

	// Verify msg delivered
	if !m.Delivered {
		t.Fatalf("Expected msg to be delivered")
	}

	// Process all pending inbox messages until the MIGRATE message is registered
	migMID := Pair{Time: p2.Clock + 1, ID: p2.ID}
	for {
		_, exists := p2.Messages[migMID]
		if exists {
			break
		}
		select {
		case env := <-p2.Inbox:
			p2.Dispatch(env)
		case <-time.After(100 * time.Millisecond):
			t.Fatalf("Expected MIGRATE transaction with MID %v to register in p2.Messages. Inbox size = %d", migMID, len(p2.Inbox))
		}

	}

	migAmcast, exists := p2.Messages[migMID]
	if !exists {
		t.Fatalf("Expected MIGRATE transaction to have been multicast and registered")
	}
	if !migAmcast.Msg.IsMigrate {
		t.Fatalf("Expected registered msg to be a migrate message")
	}
	if migAmcast.Msg.MigrateObj != "g2_obj0" {
		t.Errorf("Expected migrated object to be g2_obj0, got %s", migAmcast.Msg.MigrateObj)
	}

	// Replicate Quorums for the MIGRATE transaction to commit and deliver it
	// Populate the Messages map on all replica processes in Group 1 and Group 2
	for _, grp := range []int32{1, 2} {
		for _, pid := range net.groups[grp].Members {
			proc := net.processes[pid]
			if pid != p2.ID {
				proc.Messages[migMID] = NewAmcastMsg(3, migAmcast.Msg)
			}
		}
	}

	// Group 2 acks
	migAckG2 := AcceptAckPayload{
		MID:    migMID,
		Grp:    2,
		Ballot: []Pair{DefaultPair, DefaultPair, p2.Ballot},
		GTS:    migAmcast.LTS[2],
	}
	p2.handleAcceptAck(p2.ID, migAckG2)
	p2.handleAcceptAck(p2.ID+1, migAckG2)

	// Group 1 acks
	migAmcastG1 := NewAmcastMsg(3, migAmcast.Msg)
	migAmcastG1.LTS[1] = Pair{Time: p2.Clock, ID: 1}
	p1.Messages[migMID] = migAmcastG1 // Also populate on p1
	migAckG1 := AcceptAckPayload{
		MID:    migMID,
		Grp:    1,
		Ballot: []Pair{DefaultPair, p1.Ballot, p2.Ballot},
		GTS:    migAmcastG1.LTS[1],
	}
	p2.handleAcceptAck(p1.ID, migAckG1)
	p2.handleAcceptAck(p1.ID+1, migAckG1)

	// Verify MIGRATE has been delivered
	if !migAmcast.Delivered {
		t.Fatalf("Expected MIGRATE transaction to be delivered")
	}

	// Verify all processes in Group 2 have physically deleted the object
	for _, pid := range net.groups[2].Members {
		proc := net.processes[pid]
		// Process the sequential DELIVER broadcast to trigger local state changes
		deliverPayload := DeliverPayload{
			MID:    migMID,
			Ballot: p2.Ballot,
			LTS:    migAmcast.LTS[2],
			GTS:    migAmcast.GTS,
		}
		proc.handleDeliver(p2.ID, deliverPayload)

		if proc.LocalState["g2_obj0"] != nil {
			t.Errorf("Expected Group 2 process %d to have deleted physical object g2_obj0", proc.ID)
		}
		if _, frozen := proc.FreezedObjects["g2_obj0"]; frozen {
			t.Errorf("Expected Group 2 process %d to have unfrozen object g2_obj0", proc.ID)
		}
	}

	// Verify Group 1 process has physically created the object
	for _, pid := range net.groups[1].Members {
		proc := net.processes[pid]
		// Replicate DELIVER broadcast in Group 1
		deliverPayload := DeliverPayload{
			MID:    migMID,
			Ballot: p1.Ballot,
			LTS:    migAmcastG1.LTS[1],
			GTS:    migAmcast.GTS,
		}
		proc.handleDeliver(p1.ID, deliverPayload)

		if proc.LocalState["g2_obj0"] == nil {
			t.Errorf("Expected Group 1 process %d to have created physical object g2_obj0", proc.ID)
		}
		if proc.LocalState["g2_obj0"].Data != "Initial payload g2_obj0" {
			t.Errorf("Expected correct data payload on Group 1 process %d", proc.ID)
		}
	}

	// Verify global object registry mapping is updated to 1
	if net.Registry.GetOwner("g2_obj0") != 1 {
		t.Errorf("Expected registry owner for g2_obj0 to be Group 1, got %d", net.Registry.GetOwner("g2_obj0"))
	}
}

func drainInboxes(net *Network) {
	for _, proc := range net.processes {
		for {
			select {
			case env := <-proc.Inbox:
				proc.Dispatch(env)
			default:
				goto next
			}
		}
	next:
	}
}

func TestObjectReMigration(t *testing.T) {
	net := NewNetwork(3, 3, 2)
	p2 := net.processes[net.groups[2].Leader] // leader of Group 2

	p1 := net.processes[net.groups[1].Leader] // leader of Group 1

	// ==========================================
	// MIGRATION 1: g2_obj0 from Group 2 to Group 1
	// ==========================================

	msg1 := Message{
		MID:            Pair{Time: 1, ID: 101},
		DestGroups:     []int32{1, 2},
		Objects:        []string{"g1_obj0", "g2_obj0"},
		PreferredShard: 1,
		Value:          Payload{Val: "Txn1"},
	}

	// Pre-seed alignment vector so ShouldMigrate triggers on p2 for g2_obj0
	p2.AlignmentVector["g2_obj0"] = map[int32]int{1: 10}

	p2.handleMulticast(101, msg1)
	m1 := p2.Messages[msg1.MID]
	if m1 == nil {
		t.Fatalf("Expected msg1 to be registered")
	}

	// Replicate accept phase on Group 2 leader
	ackSelf1 := AcceptAckPayload{
		MID:    msg1.MID,
		Grp:    2,
		Ballot: []Pair{DefaultPair, DefaultPair, p2.Ballot},
		GTS:    m1.LTS[2],
	}
	p2.handleAcceptAck(p2.ID, ackSelf1)
	p2.handleAcceptAck(p2.ID+1, ackSelf1)

	// Replicate accept phase for Group 1
	m1G1 := NewAmcastMsg(3, msg1)
	m1G1.LTS[1] = Pair{Time: 2, ID: 1}
	p1.Messages[msg1.MID] = m1G1
	ackG1_1 := AcceptAckPayload{
		MID:    msg1.MID,
		Grp:    1,
		Ballot: []Pair{DefaultPair, p1.Ballot, p2.Ballot},
		GTS:    m1G1.LTS[1],
	}
	p2.handleAcceptAck(p1.ID, ackG1_1)
	p2.handleAcceptAck(p1.ID+1, ackG1_1)

	if !m1.Delivered {
		t.Fatalf("Expected msg1 to be delivered")
	}

	// Deliver msg1 on Group 1 processes as well
	for _, pid := range net.groups[1].Members {
		proc := net.processes[pid]
		proc.handleDeliver(p1.ID, DeliverPayload{
			MID:    msg1.MID,
			Ballot: p1.Ballot,
			LTS:    m1G1.LTS[1],
			GTS:    m1.GTS,
		})
	}

	// Await and dispatch MIGRATE message for migration 1
	migMID1 := Pair{Time: p2.Clock + 1, ID: p2.ID}
	for {
		_, exists := p2.Messages[migMID1]
		if exists {
			break
		}
		select {
		case env := <-p2.Inbox:
			p2.Dispatch(env)
		case <-time.After(100 * time.Millisecond):
			t.Fatalf("Expected first MIGRATE transaction to register")
		}
	}

	migAmcast1 := p2.Messages[migMID1]
	// Replicate quorums and deliver MIGRATE 1 across all processes in groups 1 and 2
	for _, grp := range []int32{1, 2} {
		for _, pid := range net.groups[grp].Members {
			proc := net.processes[pid]
			if pid != p2.ID {
				proc.Messages[migMID1] = NewAmcastMsg(3, migAmcast1.Msg)
			}
		}
	}

	migAck1G2 := AcceptAckPayload{
		MID:    migMID1,
		Grp:    2,
		Ballot: []Pair{DefaultPair, DefaultPair, p2.Ballot},
		GTS:    migAmcast1.LTS[2],
	}
	p2.handleAcceptAck(p2.ID, migAck1G2)
	p2.handleAcceptAck(p2.ID+1, migAck1G2)

	migAmcast1G1 := NewAmcastMsg(3, migAmcast1.Msg)
	migAmcast1G1.LTS[1] = Pair{Time: p2.Clock, ID: 1}
	p1.Messages[migMID1] = migAmcast1G1
	migAck1G1 := AcceptAckPayload{
		MID:    migMID1,
		Grp:    1,
		Ballot: []Pair{DefaultPair, p1.Ballot, p2.Ballot},
		GTS:    migAmcast1G1.LTS[1],
	}
	p2.handleAcceptAck(p1.ID, migAck1G1)
	p2.handleAcceptAck(p1.ID+1, migAck1G1)

	if !migAmcast1.Delivered {
		t.Fatalf("Expected first MIGRATE to be delivered")
	}

	// Apply delivery of first migration on all processes
	for _, grp := range []int32{1, 2} {
		for _, pid := range net.groups[grp].Members {
			proc := net.processes[pid]
			lts := migAmcast1.LTS[grp]
			if grp == 1 {
				lts = migAmcast1G1.LTS[1]
			}
			proc.handleDeliver(net.groups[grp].Leader, DeliverPayload{
				MID:    migMID1,
				Ballot: net.processes[net.groups[grp].Leader].Ballot,
				LTS:    lts,
				GTS:    migAmcast1.GTS,
			})
		}
	}

	drainInboxes(net)

	// Verify registry is now 1
	if net.Registry.GetOwner("g2_obj0") != 1 {
		t.Fatalf("Expected owner of g2_obj0 to be Group 1, got %d", net.Registry.GetOwner("g2_obj0"))
	}

	// ==========================================
	// MIGRATION 2: g2_obj0 back from Group 1 to Group 2
	// ==========================================

	// We propose Txn2 touching g2_obj0 with DestGroups = {2}.
	// Since Group 1 now owns g2_obj0, p1 (Group 1 leader) receives the multicast.
	// destShard = 2 != p1.GroupID (1) -> p1 freezes g2_obj0 and migrates to Group 2!
	msg2 := Message{
		MID:            Pair{Time: 3, ID: 102},
		DestGroups:     []int32{2},
		Objects:        []string{"g2_obj0"},
		PreferredShard: 2,
		Value:          Payload{Val: "Txn2"},
	}

	// Pre-seed alignment vector so ShouldMigrate triggers on p1 for g2_obj0 (now owned by Group 1)
	p1.AlignmentVector["g2_obj0"] = map[int32]int{2: 10}

	p1.handleMulticast(102, msg2)
	m2 := p1.Messages[msg2.MID]
	if m2 == nil {
		t.Fatalf("Expected msg2 to be registered on p1")
	}

	// Verify g2_obj0 is frozen on p1
	frozenOnP1, isFrozenOnP1 := p1.FreezedObjects["g2_obj0"]
	if !isFrozenOnP1 {
		t.Fatalf("Expected g2_obj0 to be frozen on p1 for migration back to Group 2")
	}
	if frozenOnP1.DestShard != 2 {
		t.Errorf("Expected dest shard to be 2, got %d", frozenOnP1.DestShard)
	}

	// Replicate accept phase on Group 1 leader p1
	ackSelf2 := AcceptAckPayload{
		MID:    msg2.MID,
		Grp:    1,
		Ballot: []Pair{DefaultPair, p1.Ballot, DefaultPair},
		GTS:    m2.LTS[1],
	}
	p1.handleAcceptAck(p1.ID, ackSelf2)
	p1.handleAcceptAck(p1.ID+1, ackSelf2)

	// Since only Group 2 is destination group for msg2, we replicate Group 2 acks
	m2G2 := NewAmcastMsg(3, msg2)
	m2G2.LTS[2] = Pair{Time: p2.Clock + 1, ID: p2.ID}
	p2.Messages[msg2.MID] = m2G2
	ackG2_2 := AcceptAckPayload{
		MID:    msg2.MID,
		Grp:    2,
		Ballot: []Pair{DefaultPair, p1.Ballot, p2.Ballot},
		GTS:    m2G2.LTS[2],
	}
	p1.handleAcceptAck(p2.ID, ackG2_2)
	p1.handleAcceptAck(p2.ID+1, ackG2_2)

	if !m2.Delivered {
		t.Fatalf("Expected msg2 to be delivered")
	}

	// Deliver msg2 on Group 2 processes as well
	for _, pid := range net.groups[2].Members {
		proc := net.processes[pid]
		proc.handleDeliver(p2.ID, DeliverPayload{
			MID:    msg2.MID,
			Ballot: p2.Ballot,
			LTS:    m2G2.LTS[2],
			GTS:    m2.GTS,
		})
	}

	// Await and dispatch MIGRATE message for migration 2
	migMID2 := Pair{Time: p1.Clock + 1, ID: p1.ID}
	for {
		_, exists := p1.Messages[migMID2]
		if exists {
			break
		}
		select {
		case env := <-p1.Inbox:
			p1.Dispatch(env)
		case <-time.After(100 * time.Millisecond):
			t.Fatalf("Expected second MIGRATE transaction to register")
		}
	}

	migAmcast2 := p1.Messages[migMID2]
	// Replicate quorums and deliver MIGRATE 2 across all processes
	for _, grp := range []int32{1, 2} {
		for _, pid := range net.groups[grp].Members {
			proc := net.processes[pid]
			if pid != p1.ID {
				proc.Messages[migMID2] = NewAmcastMsg(3, migAmcast2.Msg)
			}
		}
	}

	migAck2G1 := AcceptAckPayload{
		MID:    migMID2,
		Grp:    1,
		Ballot: []Pair{DefaultPair, p1.Ballot, DefaultPair},
		GTS:    migAmcast2.LTS[1],
	}
	p1.handleAcceptAck(p1.ID, migAck2G1)
	p1.handleAcceptAck(p1.ID+1, migAck2G1)

	migAmcast2G2 := NewAmcastMsg(3, migAmcast2.Msg)
	migAmcast2G2.LTS[2] = Pair{Time: p1.Clock, ID: 2}
	p2.Messages[migMID2] = migAmcast2G2
	migAck2G2 := AcceptAckPayload{
		MID:    migMID2,
		Grp:    2,
		Ballot: []Pair{DefaultPair, p1.Ballot, p2.Ballot},
		GTS:    migAmcast2G2.LTS[2],
	}
	p1.handleAcceptAck(p2.ID, migAck2G2)
	p1.handleAcceptAck(p2.ID+1, migAck2G2)

	if !migAmcast2.Delivered {
		t.Fatalf("Expected second MIGRATE to be delivered")
	}

	// Apply delivery of second migration on all processes
	for _, grp := range []int32{1, 2} {
		for _, pid := range net.groups[grp].Members {
			proc := net.processes[pid]
			lts := migAmcast2.LTS[grp]
			if grp == 2 {
				lts = migAmcast2G2.LTS[2]
			}
			proc.handleDeliver(net.groups[grp].Leader, DeliverPayload{
				MID:    migMID2,
				Ballot: net.processes[net.groups[grp].Leader].Ballot,
				LTS:    lts,
				GTS:    migAmcast2.GTS,
			})
		}
	}

	drainInboxes(net)

	// Verify registry is now 2
	if net.Registry.GetOwner("g2_obj0") != 2 {
		t.Fatalf("Expected owner of g2_obj0 to be Group 2, got %d", net.Registry.GetOwner("g2_obj0"))
	}

	// ==========================================
	// MIGRATION 3: g2_obj0 back to Group 1 (the re-migration!)
	// ==========================================

	// Since Group 2 owns g2_obj0 again, p2 (Group 2 leader) receives the multicast.
	msg3 := Message{
		MID:            Pair{Time: 5, ID: 103},
		DestGroups:     []int32{1, 2},
		Objects:        []string{"g1_obj0", "g2_obj0"},
		PreferredShard: 1,
		Value:          Payload{Val: "Txn3"},
	}

	// Pre-seed alignment vector so ShouldMigrate triggers on p2 for re-migration of g2_obj0
	p2.AlignmentVector["g2_obj0"] = map[int32]int{1: 10}

	p2.handleMulticast(103, msg3)
	m3 := p2.Messages[msg3.MID]
	if m3 == nil {
		t.Fatalf("Expected msg3 to be registered on p2")
	}

	// Verify g2_obj0 is frozen again on p2
	frozenOnP2, isFrozenOnP2 := p2.FreezedObjects["g2_obj0"]
	if !isFrozenOnP2 {
		t.Fatalf("Expected g2_obj0 to be frozen again on p2 for re-migration")
	}
	if frozenOnP2.DestShard != 1 {
		t.Errorf("Expected dest shard to be 1, got %d", frozenOnP2.DestShard)
	}

	// Replicate accept phase on Group 2 leader p2
	ackSelf3 := AcceptAckPayload{
		MID:    msg3.MID,
		Grp:    2,
		Ballot: []Pair{DefaultPair, DefaultPair, p2.Ballot},
		GTS:    m3.LTS[2],
	}
	p2.handleAcceptAck(p2.ID, ackSelf3)
	p2.handleAcceptAck(p2.ID+1, ackSelf3)

	// Replicate accept phase for Group 1
	m3G1 := NewAmcastMsg(3, msg3)
	m3G1.LTS[1] = Pair{Time: p2.Clock + 2, ID: 1}
	p1.Messages[msg3.MID] = m3G1
	ackG1_3 := AcceptAckPayload{
		MID:    msg3.MID,
		Grp:    1,
		Ballot: []Pair{DefaultPair, p1.Ballot, p2.Ballot},
		GTS:    m3G1.LTS[1],
	}
	p2.handleAcceptAck(p1.ID, ackG1_3)
	p2.handleAcceptAck(p1.ID+1, ackG1_3)

	if !m3.Delivered {
		t.Fatalf("Expected msg3 to be delivered")
	}

	// Await and dispatch MIGRATE message for migration 3.
	// Since MigrateKey uniquely combines (ObjectID, FreezeTime), this re-migration should succeed
	// and trigger a new MIGRATE multicast!
	migMID3 := Pair{Time: p2.Clock + 1, ID: p2.ID}
	for {
		_, exists := p2.Messages[migMID3]
		if exists {
			break
		}
		select {
		case env := <-p2.Inbox:
			p2.Dispatch(env)
		case <-time.After(100 * time.Millisecond):
			t.Fatalf("Expected third MIGRATE transaction to register. If it failed, MigrateKey tuple deduplication is broken!")
		}
	}

	migAmcast3 := p2.Messages[migMID3]
	if !migAmcast3.Msg.IsMigrate {
		t.Fatalf("Expected msg to be a migrate transaction")
	}
	if migAmcast3.Msg.MigrateObj != "g2_obj0" {
		t.Errorf("Expected migrated object to be g2_obj0, got %s", migAmcast3.Msg.MigrateObj)
	}
}

func TestClientMainShardLoadAwareRouting(t *testing.T) {
	// Create network with 3 processes per group and 3 groups
	net := NewNetwork(3, 3, 2)

	// Pre-populate leader loads
	// Leader of group 0 (process 0) has load 10
	net.processes[0].CurrentLoad = 10
	// Leader of group 1 (process 3) has load 5
	net.processes[3].CurrentLoad = 5
	// Leader of group 2 (process 6) has load 8
	net.processes[6].CurrentLoad = 8

	client := NewClient(101, net, 1, nil, 10.0)

	// Query client to resolve main shard among {0, 1, 2}
	dests := []int32{0, 1, 2}
	mainShard := client.selectMainShard(dests)

	// Shard 1 has the lowest leader load (5 < 8 < 10)
	if mainShard != 1 {
		t.Errorf("Expected main shard to be 1 (load 5), got %d", mainShard)
	}

	// Tie-breaker check: equal loads, lowest group ID should win
	net.processes[0].CurrentLoad = 5
	mainShard2 := client.selectMainShard(dests)
	if mainShard2 != 0 {
		t.Errorf("Expected main shard to be 0 (tie-breaker lowest group ID), got %d", mainShard2)
	}
}

func TestClientRateTPS(t *testing.T) {
	// Create a network with 1 process replica per group and 1 group
	net := NewNetwork(1, 1, 0)

	// Register an object to group 0
	net.Registry.Register("obj1", 0, NORMAL_OBJECT)

	// Create workload with 3 transactions
	workload := []WorkloadTxn{
		{Objects: []string{"obj1"}},
		{Objects: []string{"obj1"}},
		{Objects: []string{"obj1"}},
	}

	// Create client with rate = 20 TPS (50ms interval)
	client := NewClient(101, net, 3, workload, 20.0)

	// Track start time
	startTime := time.Now()

	// Start the client in a goroutine
	go client.Start()

	// We expect 3 multicast envelopes to arrive at the leader's inbox (process 0)
	var arrivalTimes []time.Duration
	proc := net.processes[0]

	for i := 0; i < 3; i++ {
		select {
		case env := <-proc.Inbox:
			if env.CmdType != MULTICAST {
				t.Fatalf("Expected MULTICAST command type, got %s", env.CmdType)
			}
			arrivalTimes = append(arrivalTimes, time.Since(startTime))
		case <-time.After(250 * time.Millisecond):
			t.Fatalf("Timeout waiting for message %d", i+1)
		}
	}

	// Close Inbox and DoneChan to stop client actor and rate limiter cleanly
	close(client.Inbox)
	close(client.DoneChan)

	t.Logf("Arrival times: %v", arrivalTimes)

	if len(arrivalTimes) != 3 {
		t.Fatalf("Expected exactly 3 messages, got %d", len(arrivalTimes))
	}

	// Check that the first message arrived after roughly 50ms (rate limiter interval)
	if arrivalTimes[0] < 30*time.Millisecond || arrivalTimes[0] > 75*time.Millisecond {
		t.Errorf("First message arrival time %v outside expected range (~50ms)", arrivalTimes[0])
	}

	// Check interval between 1st and 2nd message (should be ~50ms)
	diff1 := arrivalTimes[1] - arrivalTimes[0]
	if diff1 < 30*time.Millisecond || diff1 > 75*time.Millisecond {
		t.Errorf("Interval between 1st and 2nd message %v outside expected range (~50ms)", diff1)
	}

	// Check interval between 2nd and 3rd message (should be ~50ms)
	diff2 := arrivalTimes[2] - arrivalTimes[1]
	if diff2 < 30*time.Millisecond || diff2 > 75*time.Millisecond {
		t.Errorf("Interval between 2nd and 3rd message %v outside expected range (~50ms)", diff2)
	}
}
