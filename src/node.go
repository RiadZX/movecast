package main

// NodeStatus represents follower or leader role
type NodeStatus int

const (
	FOLLOWER NodeStatus = iota
	LEADER
)

func (ns NodeStatus) String() string {
	switch ns {
	case FOLLOWER:
		return "FOLLOWER"
	case LEADER:
		return "LEADER"
	default:
		return "UNKNOWN"
	}
}

// Node represents a process in a group implementing White-Box atomic multicast logic
type Node struct {
	ID           int32
	GroupID      int32
	Status       NodeStatus
	Ballot       Pair
	Clock        uint32
	Messages     map[Pair]*AmcastMsg
	CommittedGTS *PriorityQueue
	PendingLTS   *PriorityQueue
	Network      *Network
}

func NewNode(id int32, groupID int32, status NodeStatus, network *Network) *Node {
	return &Node{
		ID:           id,
		GroupID:      groupID,
		Status:       status,
		Ballot:       Pair{Time: 1, ID: network.GetGroupLeader(groupID)}, // Ballot initialized to group leader's ballot
		Clock:        0,
		Messages:     make(map[Pair]*AmcastMsg),
		CommittedGTS: NewPriorityQueue(),
		PendingLTS:   NewPriorityQueue(),
		Network:      network,
	}
}

// Dispatch incoming envelopes to their respective handlers
func (n *Node) Dispatch(env Envelope) {
	switch env.CmdType {
	case MULTICAST:
		n.handleMulticast(env.SenderID, env.Multicast)
	case ACCEPT:
		n.handleAccept(env.SenderID, env.Accept)
	case ACCEPT_ACK:
		n.handleAcceptAck(env.SenderID, env.AcceptAck)
	case DELIVER:
		n.handleDeliver(env.SenderID, env.Deliver)
	}
}

func (n *Node) handleMulticast(senderID int32, msg Message) {
	if n.Status != LEADER {
		return
	}

	m, exists := n.Messages[msg.MID]
	if !exists {
		m = NewAmcastMsg(n.Network.GroupsCount(), msg)
		m.LBallot[n.GroupID] = n.Ballot
		n.Messages[msg.MID] = m
	}

	if m.Phase == START {
		m.Phase = PROPOSED
		n.Clock++
		m.LTS[n.GroupID] = Pair{Time: n.Clock, ID: n.GroupID}
		n.PendingLTS.Push(m, m.LTS[n.GroupID])
	}

	acceptEnv := Envelope{
		SenderID: n.ID,
		CmdType:  ACCEPT,
		Accept: AcceptPayload{
			MID:    msg.MID,
			Grp:    n.GroupID,
			Ballot: n.Ballot,
			LTS:    m.LTS[n.GroupID],
			Msg:    msg,
		},
	}
	n.Network.SendToDestGroups(n.ID, acceptEnv, msg.DestGroups)
}

func (n *Node) handleAccept(senderID int32, cmd AcceptPayload) {
	m, exists := n.Messages[cmd.MID]
	if !exists {
		m = NewAmcastMsg(n.Network.GroupsCount(), cmd.Msg)
		m.LBallot[n.GroupID] = n.Ballot
		n.Messages[cmd.MID] = m
	}

	if (n.Status == LEADER || n.Status == FOLLOWER) &&
		(m.LBallot[cmd.Grp].Less(cmd.Ballot) || m.LBallot[cmd.Grp].Equal(cmd.Ballot)) &&
		!(cmd.Grp == n.GroupID && !n.Ballot.Equal(cmd.Ballot)) {

		if m.AcceptGroupCount[cmd.Grp] == 0 {
			m.AcceptGroupCount[cmd.Grp] = 1
			m.AcceptTotalCount++
		}

		if m.AcceptMaxLTS.Less(cmd.LTS) {
			m.AcceptMaxLTS = cmd.LTS
		}

		if m.Phase == ACCEPTED && cmd.LTS.Less(m.LTS[cmd.Grp]) {
			m.AcceptMaxLTS = DefaultPair
			for _, grp := range m.Msg.DestGroups {
				if m.AcceptMaxLTS.Less(m.LTS[grp]) {
					m.AcceptMaxLTS = m.LTS[grp]
				}
			}
		}

		m.LBallot[cmd.Grp] = cmd.Ballot
		m.LTS[cmd.Grp] = cmd.LTS

		if m.AcceptTotalCount != uint32(len(m.Msg.DestGroups)) {
			return
		}

		if m.Phase < COMMITTED {
			m.Phase = ACCEPTED
			m.GTS = m.AcceptMaxLTS
		}

		if n.Clock < m.GTS.Time {
			n.Clock = m.GTS.Time
		}

		ballots := make([]Pair, len(m.LBallot))
		copy(ballots, m.LBallot)

		ackEnv := Envelope{
			SenderID: n.ID,
			CmdType:  ACCEPT_ACK,
			AcceptAck: AcceptAckPayload{
				MID:    cmd.MID,
				Grp:    n.GroupID,
				Ballot: ballots,
				GTS:    m.GTS,
			},
		}

		for _, grp := range m.Msg.DestGroups {
			leaderID := m.LBallot[grp].ID
			if leaderID == -1 {
				leaderID = n.Network.GetGroupLeader(grp)
			}
			n.Network.SendToPeer(n.ID, ackEnv, leaderID)
		}
	}
}

func (n *Node) resetAcceptAckCounters(m *AmcastMsg) {
	m.AcceptAckTotalCount = 0
	for i := range m.AcceptAckGroupReady {
		m.AcceptAckGroupReady[i] = 0
		m.AcceptAckGroupCount[i] = 0
	}
	m.AcceptAckCounts = make(map[int32]bool)
}

func (n *Node) handleAcceptAck(senderID int32, cmd AcceptAckPayload) {
	if n.Status != LEADER {
		return
	}

	m, exists := n.Messages[cmd.MID]
	if !exists {
		return
	}

	updatedComponents := 0
	for i := 0; i < int(m.GroupsCount); i++ {
		if m.LBallot[i].Less(cmd.Ballot[i]) {
			if !m.LBallot[i].Equal(DefaultPair) {
				updatedComponents++
			}
			m.LBallot[i] = cmd.Ballot[i]
		} else if cmd.Ballot[i].Less(m.LBallot[i]) {
			return // Outdated ballot, ignore
		}
	}

	if updatedComponents > 0 {
		n.resetAcceptAckCounters(m)
	}

	if !m.AcceptAckCounts[senderID] {
		m.AcceptAckCounts[senderID] = true
		m.AcceptAckGroupCount[cmd.Grp]++
	}

	nodeCountInGroup := n.Network.GetGroupNodeCount(cmd.Grp)
	quorumSize := uint32(nodeCountInGroup/2 + 1)

	if m.AcceptAckGroupCount[cmd.Grp] >= quorumSize {
		if m.AcceptAckGroupReady[cmd.Grp] == 0 {
			m.AcceptAckGroupReady[cmd.Grp] = 1
			m.AcceptAckTotalCount++
		}
	}

	if m.AcceptAckTotalCount != uint32(len(m.Msg.DestGroups)) {
		return
	}

	if m.Phase < COMMITTED {
		if m.Phase < ACCEPTED {
			m.GTS = cmd.GTS
			if n.Clock < m.GTS.Time {
				n.Clock = m.GTS.Time
			}
		}
		m.Phase = COMMITTED
		n.PendingLTS.Remove(m)
		n.CommittedGTS.Push(m, m.GTS)
	}

	// Safety check barrier for delivery
	tryNext := true
	for tryNext && n.CommittedGTS.Size() > 0 {
		tryNext = false
		iMsg := n.CommittedGTS.Peek()
		if iMsg == nil {
			break
		}

		if iMsg.Phase == COMMITTED && !iMsg.Delivered {
			jMsg := n.PendingLTS.Peek()
			if jMsg != nil && jMsg.LTS[n.GroupID].Less(iMsg.GTS) && jMsg.Phase != COMMITTED {
				break // GTS Safety Barrier: wait for pending LTS to commit
			}

			n.CommittedGTS.Pop()
			tryNext = true

			deliverEnv := Envelope{
				SenderID: n.ID,
				CmdType:  DELIVER,
				Deliver: DeliverPayload{
					MID:    iMsg.Msg.MID,
					Ballot: n.Ballot,
					LTS:    iMsg.LTS[n.GroupID],
					GTS:    iMsg.GTS,
				},
			}

			n.Network.SendToGroup(n.ID, deliverEnv, n.GroupID)

			if iMsg.Msg.DestGroups[0] == n.GroupID {
				n.Network.SendToClient(n.ID, deliverEnv, iMsg.Msg.MID.ID)
			}
			iMsg.Delivered = true
		}
	}
}

func (n *Node) handleDeliver(senderID int32, cmd DeliverPayload) {
	if (n.Status == FOLLOWER || n.Status == LEADER) &&
		n.Ballot.Equal(cmd.Ballot) {

		m, exists := n.Messages[cmd.MID]
		if !exists {
			return
		}

		m.LTS[n.GroupID] = cmd.LTS
		m.GTS = cmd.GTS
		m.Phase = COMMITTED
		m.Delivered = true

		if n.Clock < m.GTS.Time {
			n.Clock = m.GTS.Time
		}
	}
}
