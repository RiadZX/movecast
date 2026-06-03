package main

import (
	"fmt"
	"maps"
)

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

// Process represents a process in a group implementing White-Box atomic multicast logic with Movecast object migration
type Process struct {
	ID       int32
	GroupID  int32
	Status   ProcessStatus
	Ballot   Pair
	Clock    uint32
	Messages map[Pair]*AmcastMsg
	GlobalTS *PriorityQueue
	LocalTS  *PriorityQueue
	Network  *Network
	Inbox    chan Envelope

	// Movecast specific state:
	LocalState          map[string]*DBObject    // ObjectID -> physical DBObject record
	FreezedObjects      map[string]FrozenObject // ObjectID -> FrozenObject
	SentMigrateMessages map[MigrateKey]bool     // Set of (ObjectID, FreezeTime) to prevent duplicate multicast dispatches

	// ShardScheduler state:
	CurrentLoad     int                      // Sliding window sum of recent transaction costs
	RecentCosts     *SlidingWindow           // Circular buffer of recent per-transaction costs
	AlignmentVector map[string]map[int32]int // Object -> (Group ID -> alignment score)

	// this is for the sliding window shardscheudler.
	RecentAlignments     []*TxAlignmentDeltas
	RecentAlignmentsHead int
	RecentAlignmentsSize int
	RecentAlignmentsCap  int

	DeliveredMessages map[Pair]bool
}

func NewProcess(id int32, groupID int32, status ProcessStatus, network *Network) *Process {
	return &Process{
		ID:                   id,
		GroupID:              groupID,
		Status:               status,
		Ballot:               Pair{Time: 1, ID: network.GetGroupLeader(groupID)}, // Ballot initialized to group leader's ballot
		Clock:                0,
		Messages:             make(map[Pair]*AmcastMsg),
		GlobalTS:             NewPriorityQueue(),
		LocalTS:              NewPriorityQueue(),
		Network:              network,
		Inbox:                make(chan Envelope, 100_000), // 100k messages in buffer max
		LocalState:           make(map[string]*DBObject),
		FreezedObjects:       make(map[string]FrozenObject),
		SentMigrateMessages:  make(map[MigrateKey]bool),
		CurrentLoad:          0,
		RecentCosts:          NewSlidingWindow(network.WindowSize),
		AlignmentVector:      make(map[string]map[int32]int),
		RecentAlignments:     make([]*TxAlignmentDeltas, network.WindowSize),
		RecentAlignmentsHead: 0,
		RecentAlignmentsSize: 0,
		RecentAlignmentsCap:  network.WindowSize,
		DeliveredMessages:    make(map[Pair]bool),
	}
}

// MainShard returns the client-specified preferred shard for this transaction.
func (p *Process) MainShard(msg Message) int32 {
	return msg.PreferredShard
}

// ShouldMigrate uses the alignment vector to decide whether to migrate an object.
// Migration triggers when cross-shard alignment exceeds same-shard alignment by the penalty ratio.
// Returns false unconditionally when MovecastEnabled is false (pure whitebox mode).
func (p *Process) ShouldMigrate(obj string, destShard int32) bool {
	if !p.Network.MovecastEnabled {
		return false
	}

	// anchor objects never migrate and are stuck in this shard.
	physicalRecord := p.LocalState[obj]
	if physicalRecord != nil && physicalRecord.Type == ANCHOR_OBJECT {
		return false
	}

	// if we own this object already, then no need to migrate it to ourselves.
	if destShard == p.GroupID {
		return false // Can't migrate to self
	}

	v, exists := p.AlignmentVector[obj]
	if !exists {
		return false // No cross-shard history → no reason to migrate
	}

	alignmentToCurrent := v[p.GroupID] // this is V_sh
	alignmentToOthers := 0             // this is sum(V) - V_sh
	for g, val := range v {
		if g != p.GroupID {
			alignmentToOthers += val
		}
	}

	// Pseudocode: CROSS_SHARD_PENALTY * alignment_to_current < alignment_to_others
	return p.Network.CrossShardPenalty*alignmentToCurrent < alignmentToOthers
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
	default:
		panic("unhandled default case")
	}
}

func (p *Process) handleMulticast(senderID int32, msg Message) {
	if p.Status != LEADER {
		return
	}

	if p.DeliveredMessages[msg.MID] {
		return
	}

	m, exists := p.Messages[msg.MID]
	if !exists {
		m = NewAmcastMsg(p.Network.GroupsCount(), msg)
		m.LBallot[p.GroupID] = p.Ballot
		p.Messages[msg.MID] = m
	}

	if m.Phase == START {
		p.Clock++
		m.LTS[p.GroupID] = Pair{Time: p.Clock, ID: p.GroupID}
		p.LocalTS.Push(m, m.LTS[p.GroupID])
		m.Phase = PROPOSED

		hasFrozenObj := false
		var frozenObj string
		var freezeTime uint32

		// Movecast Addition: Determine if objects should be frozen
		destShard := p.MainShard(msg)
		if destShard != p.GroupID {
			for _, obj := range msg.Objects {
				physicalRecord := p.LocalState[obj]
				// Only freeze objects we physically own, that are normal objects, and are not already frozen
				if physicalRecord != nil && physicalRecord.Type == NORMAL_OBJECT {
					if alreadyFrozen, exists := p.FreezedObjects[obj]; exists {
						hasFrozenObj = true
						frozenObj = obj
						freezeTime = alreadyFrozen.FreezeTime
					} else {
						if p.ShouldMigrate(obj, destShard) {
							p.FreezedObjects[obj] = FrozenObject{
								ObjectID:   obj,
								DestShard:  destShard,
								FreezeTime: p.Clock,
							}
							if p.Network.Telemetry != nil {
								p.Network.Telemetry.Record(TelemetryEvent{
									EventType: "migration_start",
									ObjID:     obj,
									SrcGroup:  p.GroupID,
									DstGroup:  destShard,
								})
							}
							if p.Network.Verbose {
								fmt.Printf("[Process %d, Group %d] FREEZING object %s for migration to Group %d (FreezeTime: %d)\n", p.ID, p.GroupID, obj, destShard, p.Clock)
							}
							hasFrozenObj = true
							frozenObj = obj
							freezeTime = p.Clock

							break // limit to freezing 1 object per message.
						}
					}
				}
			}
		}

		// Movecast Addition: Convert to NOOP if touching any currently frozen object
		if !hasFrozenObj {
			for _, obj := range msg.Objects {
				if alreadyFrozen, exists := p.FreezedObjects[obj]; exists {
					hasFrozenObj = true
					frozenObj = obj
					freezeTime = alreadyFrozen.FreezeTime
					break
				}
			}
		}

		if hasFrozenObj || m.MsgStatus == NOOP {
			m.MsgStatus = NOOP
			m.FrozenObj = frozenObj
			m.FreezeTime = freezeTime
			if p.Network.Verbose {
				fmt.Printf("[Process %d, Group %d] NOOP CONVERSION: Transaction %v converted to NOOP due to frozen object %s (FreezeTime: %d).\n", p.ID, p.GroupID, msg.MID, frozenObj, freezeTime)
			}
		} else {
			m.MsgStatus = NORMAL
		}
	}

	acceptEnv := Envelope{
		SenderID: p.ID,
		CmdType:  ACCEPT,
		Accept: AcceptPayload{
			MID:        msg.MID,
			Grp:        p.GroupID,
			Ballot:     p.Ballot,
			LTS:        m.LTS[p.GroupID],
			Msg:        msg,
			MsgStatus:  m.MsgStatus,
			Freezed:    maps.Clone(p.FreezedObjects),
			FrozenObj:  m.FrozenObj,
			FreezeTime: m.FreezeTime,
		},
	}
	p.Network.SendToDestGroups(p.ID, acceptEnv, msg.DestGroups) // send to every process in every dest group
}

func (p *Process) handleAccept(senderID int32, payload AcceptPayload) {
	if p.DeliveredMessages[payload.MID] {
		return
	}

	m, exists := p.Messages[payload.MID]
	if !exists {
		m = NewAmcastMsg(p.Network.GroupsCount(), payload.Msg)
		m.LBallot[p.GroupID] = p.Ballot
		p.Messages[payload.MID] = m
	}

	if (p.Status == LEADER || p.Status == FOLLOWER) &&
		(m.LBallot[payload.Grp].LessOrEqual(payload.Ballot)) &&
		!(payload.Grp == p.GroupID && !p.Ballot.Equal(payload.Ballot)) {

		if m.AcceptGroupCount[payload.Grp] == 0 {
			m.AcceptGroupCount[payload.Grp] = 1
			m.AcceptTotalCount++
		}

		if m.AcceptMaxLTS.Less(payload.LTS) {
			m.AcceptMaxLTS = payload.LTS
		}

		if m.Phase == ACCEPTED && payload.LTS.Less(m.LTS[payload.Grp]) {
			m.AcceptMaxLTS = DefaultPair
			for _, grp := range m.Msg.DestGroups {
				if m.AcceptMaxLTS.Less(m.LTS[grp]) {
					m.AcceptMaxLTS = m.LTS[grp]
				}
			}
		}

		m.LBallot[payload.Grp] = payload.Ballot
		m.LTS[payload.Grp] = payload.LTS

		// Movecast: Adopt leader's message status
		// This also does the "if any status is NOOP -> we do NOOP" from the pseudocode
		// as it doesnt ever set it back to normal if it has been set to NOOP.
		if p.Network.MovecastEnabled && payload.MsgStatus == NOOP {
			m.MsgStatus = NOOP
			m.FrozenObj = payload.FrozenObj
			m.FreezeTime = payload.FreezeTime
		}

		// Movecast Sync the leaders freeze set with ours.
		if p.Network.MovecastEnabled && payload.Grp == p.GroupID && p.Status != LEADER {
			p.FreezedObjects = make(map[string]FrozenObject)
			for obj, frozen := range payload.Freezed {
				if p.LocalState[obj] != nil {
					p.FreezedObjects[obj] = frozen
				}
			}
		}

		// Speculatively advance clock to the max proposed time
		if p.Clock < payload.LTS.Time {
			p.Clock = payload.LTS.Time
		}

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
				MID:        payload.MID,
				Grp:        p.GroupID,
				Ballot:     ballots,
				GTS:        m.GTS,
				MsgStatus:  m.MsgStatus,
				FrozenObj:  m.FrozenObj,
				FreezeTime: m.FreezeTime,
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

	if p.DeliveredMessages[cmd.MID] {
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

	if p.Network.MovecastEnabled && cmd.MsgStatus == NOOP {
		m.MsgStatus = NOOP
		if m.FrozenObj == "" {
			m.FrozenObj = cmd.FrozenObj
			m.FreezeTime = cmd.FreezeTime
		}
	}

	if m.Phase < COMMITTED {
		if m.Phase < ACCEPTED {
			m.GTS = cmd.GTS
			if p.Clock < m.GTS.Time {
				p.Clock = m.GTS.Time
			}
		}
		m.Phase = COMMITTED
		if !m.Delivered {
			p.LocalTS.Remove(m)
			p.GlobalTS.Push(m, m.GTS)
		}
	}

	// Safety check barrier for delivery
	tryNext := true
	for tryNext && p.GlobalTS.Size() > 0 {
		tryNext = false
		iMsg := p.GlobalTS.Peek()
		if iMsg == nil {
			break
		}

		if iMsg.Phase == COMMITTED {
			if iMsg.Delivered {
				p.GlobalTS.Pop()
				tryNext = true
				continue
			}

			jMsg := p.LocalTS.Peek()
			if jMsg != nil && jMsg.LTS[p.GroupID].Less(iMsg.GTS) && jMsg.Phase != COMMITTED {
				break // GTS Safety Barrier: wait for pending LTS to commit
			}

			p.GlobalTS.Pop()
			tryNext = true

			deliverEnv := Envelope{
				SenderID: p.ID,
				CmdType:  DELIVER,
				Deliver: DeliverPayload{
					MID:       iMsg.Msg.MID,
					Ballot:    p.Ballot,
					LTS:       iMsg.LTS[p.GroupID],
					GTS:       iMsg.GTS,
					MsgStatus: iMsg.MsgStatus,
				},
			}

			// send to own group to replicate.
			p.Network.SendToGroup(p.ID, deliverEnv, p.GroupID)

			// the coordinator (first group) send responses to the client.
			if iMsg.Msg.DestGroups[0] == p.GroupID {
				if iMsg.MsgStatus == NOOP {
					errorEnv := Envelope{
						SenderID: p.ID,
						CmdType:  CLIENT_ERROR,
						ClientError: ClientErrorPayload{
							MID:        iMsg.Msg.MID,
							Reason:     "NOOP message - not executing due to migration. please try when migration is done.",
							FrozenObj:  iMsg.FrozenObj,
							FreezeTime: iMsg.FreezeTime,
						},
					}
					p.Network.SendToClient(p.ID, errorEnv, iMsg.Msg.MID.ID)
				} else {
					if iMsg.Msg.IsMigrate {
						// migrate messages are internal, so the client should never know about them.
					} else {
						p.Network.SendToClient(p.ID, deliverEnv, iMsg.Msg.MID.ID)
					}
				}
			}

			iMsg.Delivered = true
		}
	}
}

func (p *Process) handleDeliver(senderID int32, cmd DeliverPayload) {
	// these checks are useless as we assume no crashes, but for correctness we keep them.
	if (p.Status == FOLLOWER || p.Status == LEADER) &&
		p.Ballot.Equal(cmd.Ballot) {

		if p.DeliveredMessages[cmd.MID] {
			return
		}

		m, exists := p.Messages[cmd.MID]
		if !exists {
			return
		}
		defer delete(p.Messages, cmd.MID) // this is an optimisation. we do not need to keep the message if we are done with it.
		p.DeliveredMessages[cmd.MID] = true

		m.Phase = COMMITTED
		m.LTS[p.GroupID] = cmd.LTS
		m.GTS = cmd.GTS

		// Movecast sync: Make NOOP status strictly sticky and one-way
		if cmd.MsgStatus == NOOP || m.MsgStatus == NOOP {
			m.MsgStatus = NOOP
		} else {
			m.MsgStatus = cmd.MsgStatus
		}

		if p.Clock < m.GTS.Time {
			p.Clock = m.GTS.Time
		}

		m.Delivered = true

		// part below is only important for movecast.
		if !p.Network.MovecastEnabled {
			return
		}

		// todo the application layer, which is on top of this, is responsible for handling
		// stale object routing  which could cause another shard to commit successfully
		// while this shard committed a message , but the object is not here anymore.
		// and then the application might have to do some kind of repair or rollback.

		// this is the trigger for migration in the pseudocode.
		// it is placed here rather than in a separate goroutine as
		// logically, the condition can only trigger if some object has been delivered.
		// so instead of some background goroutine polling, we check it after every delivery
		// this might not be the best design choice, but for now for simulation purposes its fine.
		// we make them run in the background.
		for _, obj := range m.Msg.Objects {
			p.migrationCheck(obj)
		}

		if m.MsgStatus == NOOP {
			// Do not execute NOOP message
			return
		}

		if m.Msg.IsMigrate {
			p.applyMigration(m.Msg)
		} else {
			p.updateSchedulerState(m.Msg)
			if p.Network.Verbose {
				fmt.Printf("[Process %d, Group %d] DELIVERED normal transaction %v: %s (Objects: %v)\n", p.ID, p.GroupID, m.Msg.MID, m.Msg.Value.Val, m.Msg.Objects)
			}
		}

	}
}

func (p *Process) migrationCheck(obj string) {
	if p.Status != LEADER {
		return
	}

	frozen, isFrozen := p.FreezedObjects[obj]
	if !isFrozen {
		return
	}

	// "if (obj, dest_shard, freeze_time) not in sent_migrate_messages"
	key := MigrateKey{ObjectID: obj, FreezeTime: frozen.FreezeTime}
	if p.SentMigrateMessages[key] {
		return
	}

	// "if all messages related to obj with LocalTS < freeze_time are Delivered:"
	if p.arePrecedingMessagesDelivered(obj, frozen.FreezeTime) {
		physicalRecord := p.LocalState[obj]
		if physicalRecord == nil {
			physicalRecord = NewDBObject(obj, fmt.Sprintf("Fallback payload for %s", obj), NORMAL_OBJECT)
		}

		if p.Network.Verbose {
			fmt.Printf("[Process %d, Group %d] LIVENESS MET: Preceding txns for %s delivered. Multicasting MIGRATE to Group %d...\n", p.ID, p.GroupID, obj, frozen.DestShard)
		}

		p.Clock++
		migMID := Pair{Time: p.Clock, ID: p.ID}
		migMsg := Message{
			MID:            migMID,
			DestGroups:     []int32{p.GroupID, frozen.DestShard},
			Objects:        []string{fmt.Sprintf("anchor_g%d", p.GroupID), fmt.Sprintf("anchor_g%d", frozen.DestShard)},
			IsMigrate:      true,
			MigrateObj:     obj,
			MigrateData:    physicalRecord,
			SrcGroup:       p.GroupID,
			DstGroup:       frozen.DestShard,
			FreezeTime:     frozen.FreezeTime,
			PreferredShard: frozen.DestShard,
			Value: Payload{
				Val: "MIGRATE:" + obj,
			},
		}

		// Send multicast
		p.Network.Multicast(p.ID, migMsg)

		// sent_migrate_messages.add((obj, dest_shard, freeze_time))
		p.SentMigrateMessages[key] = true
	}
}

func (p *Process) arePrecedingMessagesDelivered(obj string, freezeTime uint32) bool {
	// p.Messages now only contains active, undelivered in-flight messages.
	for _, m := range p.Messages {
		if m.Delivered {
			continue
		}
		touches := false
		for _, o := range m.Msg.Objects {
			if o == obj {
				touches = true
				break
			}
		}

		if touches {
			lts := m.LTS[p.GroupID]
			if lts.Time > 0 && lts.Time < freezeTime {
				return false
			}
		}
	}
	return true
}

func (p *Process) applyMigration(msg Message) {
	// update global registry
	p.Network.Registry.UpdateOwner(msg.MigrateObj, msg.DstGroup)

	if p.GroupID == msg.SrcGroup {
		// Physically remove object from local database
		delete(p.LocalState, msg.MigrateObj)
		// Remove from freezed objects (unfreeze!)
		delete(p.FreezedObjects, msg.MigrateObj)
		// Remove alignment vector entry since we no longer have any physical presence of this object (it is now fully migrated and remote)
		delete(p.AlignmentVector, msg.MigrateObj)
		if p.Network.Verbose {
			fmt.Printf("[Process %d, Group %d] MIGRATION COMPLETE: Physically deleted object %s. Object is now UNFROZEN.\n", p.ID, p.GroupID, msg.MigrateObj)
		}
	}

	if p.GroupID == msg.DstGroup {
		p.LocalState[msg.MigrateObj] = msg.MigrateData
		// Initialize fresh alignment vector
		p.AlignmentVector[msg.MigrateObj] = make(map[int32]int)
		if p.Status == LEADER {
			// this is to track metrics.
			p.Network.IncrementMigrationCount()
			if p.Network.Telemetry != nil {
				p.Network.Telemetry.Record(TelemetryEvent{
					EventType: "migration_complete",
					ObjID:     msg.MigrateObj,
					SrcGroup:  msg.SrcGroup,
					DstGroup:  msg.DstGroup,
				})
			}
			// Notify the client that migration completed!
			mCompleteEnv := Envelope{
				SenderID: p.ID,
				CmdType:  MIGRATION_COMPLETE,
				MigrationComplete: MigrationCompletePayload{
					ObjectID:   msg.MigrateObj,
					FreezeTime: msg.FreezeTime,
				},
			}
			p.Network.SendToClient(p.ID, mCompleteEnv, -1)
		}
		if p.Network.Verbose {
			fmt.Printf("[Process %d, Group %d] MIGRATION COMPLETE: Physically created object %s with payload: '%s'.\n", p.ID, p.GroupID, msg.MigrateObj, msg.MigrateData.Data)
		}
	}
}

// updateSchedulerState updates alignment vectors and load tracking after a normal transaction delivery.
func (p *Process) updateSchedulerState(msg Message) {
	isCrossShard := len(msg.DestGroups) > 1
	baseCost := p.Network.IntraShardPenalty
	if isCrossShard {
		baseCost = p.Network.CrossShardPenalty
	}
	cost := baseCost * len(msg.Objects)

	// Sliding window load tracking
	evictedCosts := p.RecentCosts.Push(cost)
	p.CurrentLoad += cost - evictedCosts

	// Pre-resolve owner groups
	objOwners := make(map[string]int32, len(msg.Objects))
	for _, o := range msg.Objects {
		objOwners[o] = p.Network.Registry.GetOwner(o)
	}

	var txDeltas []AlignmentIncrement

	// Update alignment vectors for objects we own
	for _, obj := range msg.Objects {
		if p.LocalState[obj] != nil { // own_objs(m): only objects physically in our local state
			// Own-group alignment increment
			ownGrp := p.GroupID
			if p.AlignmentVector[obj] == nil {
				p.AlignmentVector[obj] = make(map[int32]int)
			}
			p.AlignmentVector[obj][ownGrp] += cost
			txDeltas = append(txDeltas, AlignmentIncrement{ObjectID: obj, GroupID: ownGrp, Cost: cost})

			// Co-occurrence with other objects in the transaction
			for _, otherObj := range msg.Objects {
				if otherObj != obj {
					otherGrp := objOwners[otherObj]
					if otherGrp != -1 {
						p.AlignmentVector[obj][otherGrp] += cost
						txDeltas = append(txDeltas, AlignmentIncrement{ObjectID: obj, GroupID: otherGrp, Cost: cost})
					}
				}
			}
		}
	}

	// Sliding window alignment decay
	evictedAlignments := p.PushAlignmentDeltas(&TxAlignmentDeltas{Deltas: txDeltas})
	if evictedAlignments != nil {
		for _, delta := range evictedAlignments.Deltas {
			if v, exists := p.AlignmentVector[delta.ObjectID]; exists {
				v[delta.GroupID] -= delta.Cost
				if v[delta.GroupID] <= 0 {
					delete(v, delta.GroupID)
				}
				if len(v) == 0 {
					delete(p.AlignmentVector, delta.ObjectID)
				}
			}
		}
	}
}

func (p *Process) PushAlignmentDeltas(val *TxAlignmentDeltas) *TxAlignmentDeltas {
	if p.RecentAlignmentsCap == 0 {
		return nil
	}
	var evicted *TxAlignmentDeltas
	if p.RecentAlignmentsSize == p.RecentAlignmentsCap {
		evicted = p.RecentAlignments[p.RecentAlignmentsHead]
	} else {
		p.RecentAlignmentsSize++
	}
	p.RecentAlignments[p.RecentAlignmentsHead] = val
	p.RecentAlignmentsHead = (p.RecentAlignmentsHead + 1) % p.RecentAlignmentsCap
	return evicted
}
