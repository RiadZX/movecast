package main

// ProcessStatus represents follower or leader role
type ProcessStatus int

const (
	FOLLOWER ProcessStatus = iota
	LEADER
)

func (ps ProcessStatus) String() string {
	switch ps {
	case FOLLOWER:
		return "FOLLOWER"
	case LEADER:
		return "LEADER"
	default:
		return "UNKNOWN"
	}
}

// Process represents a process in a group implementing White-Box atomic multicast logic
type Process struct {
	ID           int32
	GroupID      int32
	Status       ProcessStatus
	Ballot       Pair
	Clock        uint32
	Messages     map[Pair]*AmcastMsg
	CommittedGTS *PriorityQueue
	PendingLTS   *PriorityQueue
	Network      *Network
	Inbox        chan Envelope
}

func NewProcess(id int32, groupID int32, status ProcessStatus, network *Network) *Process {
	return &Process{
		ID:           id,
		GroupID:      groupID,
		Status:       status,
		Ballot:       Pair{Time: 1, ID: network.GetGroupLeader(groupID)}, // Ballot initialized to group leader's ballot
		Clock:        0,
		Messages:     make(map[Pair]*AmcastMsg),
		CommittedGTS: NewPriorityQueue(),
		PendingLTS:   NewPriorityQueue(),
		Network:      network,
		Inbox:        make(chan Envelope, 100_000), // 100k messages in buffer max. this should probably be changed.
	}
}

// Start runs the process's single-threaded actor loop processing incoming messages
func (p *Process) Start() {
	for env := range p.Inbox {
		p.Dispatch(env)
	}
}

// Dispatch incoming envelopes to their respective handlers
func (p *Process) Dispatch(env Envelope) {
	switch env.CmdType {
	case MULTICAST:
		p.handleMulticast(env.SenderID, env.Multicast)
	case ACCEPT:
		p.handleAccept(env.SenderID, env.Accept)
	case ACCEPT_ACK:
		p.handleAcceptAck(env.SenderID, env.AcceptAck)
	case DELIVER:
		p.handleDeliver(env.SenderID, env.Deliver)
	}
}

func (p *Process) handleMulticast(senderID int32, msg Message) {
	if p.Status != LEADER {
		return
	}

	m, exists := p.Messages[msg.MID]
	if !exists {
		m = NewAmcastMsg(p.Network.GroupsCount(), msg)
		m.LBallot[p.GroupID] = p.Ballot
		p.Messages[msg.MID] = m
	}

	if m.Phase == START {
		m.Phase = PROPOSED
		p.Clock++
		m.LTS[p.GroupID] = Pair{Time: p.Clock, ID: p.GroupID}
		p.PendingLTS.Push(m, m.LTS[p.GroupID])
	}

	acceptEnv := Envelope{
		SenderID: p.ID,
		CmdType:  ACCEPT,
		Accept: AcceptPayload{
			MID:    msg.MID,
			Grp:    p.GroupID,
			Ballot: p.Ballot,
			LTS:    m.LTS[p.GroupID],
			Msg:    msg,
		},
	}
	p.Network.SendToDestGroups(p.ID, acceptEnv, msg.DestGroups)
}

func (p *Process) handleAccept(senderID int32, cmd AcceptPayload) {
	m, exists := p.Messages[cmd.MID]
	if !exists {
		m = NewAmcastMsg(p.Network.GroupsCount(), cmd.Msg)
		m.LBallot[p.GroupID] = p.Ballot
		p.Messages[cmd.MID] = m
	}

	if (p.Status == LEADER || p.Status == FOLLOWER) &&
		(m.LBallot[cmd.Grp].Less(cmd.Ballot) || m.LBallot[cmd.Grp].Equal(cmd.Ballot)) &&
		!(cmd.Grp == p.GroupID && !p.Ballot.Equal(cmd.Ballot)) {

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

		if p.Clock < m.GTS.Time {
			p.Clock = m.GTS.Time
		}

		ballots := make([]Pair, len(m.LBallot))
		copy(ballots, m.LBallot)

		ackEnv := Envelope{
			SenderID: p.ID,
			CmdType:  ACCEPT_ACK,
			AcceptAck: AcceptAckPayload{
				MID:    cmd.MID,
				Grp:    p.GroupID,
				Ballot: ballots,
				GTS:    m.GTS,
			},
		}

		for _, grp := range m.Msg.DestGroups {
			leaderID := m.LBallot[grp].ID
			if leaderID == -1 {
				leaderID = p.Network.GetGroupLeader(grp)
			}
			p.Network.SendToPeer(p.ID, ackEnv, leaderID)
		}
	}
}

func (p *Process) resetAcceptAckCounters(m *AmcastMsg) {
	m.AcceptAckTotalCount = 0
	for i := range m.AcceptAckGroupReady {
		m.AcceptAckGroupReady[i] = 0
		m.AcceptAckGroupCount[i] = 0
	}
	m.AcceptAckCounts = make(map[int32]bool)
}

func (p *Process) handleAcceptAck(senderID int32, cmd AcceptAckPayload) {
	if p.Status != LEADER {
		return
	}

	m, exists := p.Messages[cmd.MID]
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
		p.resetAcceptAckCounters(m)
	}

	if !m.AcceptAckCounts[senderID] {
		m.AcceptAckCounts[senderID] = true
		m.AcceptAckGroupCount[cmd.Grp]++
	}

	processCountInGroup := p.Network.GetGroupProcessCount(cmd.Grp)
	quorumSize := uint32(processCountInGroup/2 + 1)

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
			if p.Clock < m.GTS.Time {
				p.Clock = m.GTS.Time
			}
		}
		m.Phase = COMMITTED
		p.PendingLTS.Remove(m)
		p.CommittedGTS.Push(m, m.GTS)
	}

	// Safety check barrier for delivery
	tryNext := true
	for tryNext && p.CommittedGTS.Size() > 0 {
		tryNext = false
		iMsg := p.CommittedGTS.Peek()
		if iMsg == nil {
			break
		}

		if iMsg.Phase == COMMITTED && !iMsg.Delivered {
			jMsg := p.PendingLTS.Peek()
			if jMsg != nil && jMsg.LTS[p.GroupID].Less(iMsg.GTS) && jMsg.Phase != COMMITTED {
				break // GTS Safety Barrier: wait for pending LTS to commit
			}

			p.CommittedGTS.Pop()
			tryNext = true

			deliverEnv := Envelope{
				SenderID: p.ID,
				CmdType:  DELIVER,
				Deliver: DeliverPayload{
					MID:    iMsg.Msg.MID,
					Ballot: p.Ballot,
					LTS:    iMsg.LTS[p.GroupID],
					GTS:    iMsg.GTS,
				},
			}

			p.Network.SendToGroup(p.ID, deliverEnv, p.GroupID)

			if iMsg.Msg.DestGroups[0] == p.GroupID {
				if p.Network.ShouldMockFailure() {
					errorEnv := Envelope{
						SenderID: p.ID,
						CmdType:  CLIENT_ERROR,
						ClientError: ClientErrorPayload{
							MID:    iMsg.Msg.MID,
							Reason: "NOOP message - not executing due to migration. please try when migration is done.",
						},
					}
					p.Network.SendToClient(p.ID, errorEnv, iMsg.Msg.MID.ID)
				} else {
					p.Network.SendToClient(p.ID, deliverEnv, iMsg.Msg.MID.ID)
				}
			}
			iMsg.Delivered = true
		}
	}
}

func (p *Process) handleDeliver(senderID int32, cmd DeliverPayload) {
	if (p.Status == FOLLOWER || p.Status == LEADER) &&
		p.Ballot.Equal(cmd.Ballot) {

		m, exists := p.Messages[cmd.MID]
		if !exists {
			return
		}

		m.LTS[p.GroupID] = cmd.LTS
		m.GTS = cmd.GTS
		m.Phase = COMMITTED
		m.Delivered = true

		if p.Clock < m.GTS.Time {
			p.Clock = m.GTS.Time
		}
	}
}
