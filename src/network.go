package main

import (
	"fmt"
	"sync"
	"time"
)

// Network maintains the routing mesh, process membership, and communication channels
type Network struct {
	processes         []*Process
	groups            []Group // Group ID -> Group details
	Client            *Client
	IntraGroupLatency time.Duration
	InterGroupLatency time.Duration
	Registry          *ObjectRegistry
	MovecastEnabled   bool       // When false, disables ShardScheduler/migration (pure whitebox mode)
	Verbose           bool       // When false, disables high-frequency transaction logging
	CrossShardPenalty int        // Dynamic cost penalty for cross-shard transactions
	IntraShardPenalty int        // Dynamic cost penalty for intra-shard transactions
	WindowSize        int        // Dynamic ShardScheduler sliding window size
	MigrationCount    int        // Total successful object migrations tracked
	Telemetry         *Telemetry // Tabular event telemetry system
	mu                sync.Mutex
}

func NewNetwork(processesPerGroup int, groupsCount int, objectsPerGroup int) *Network {
	clusterSize := processesPerGroup * groupsCount
	net := &Network{
		processes:         make([]*Process, clusterSize),
		groups:            make([]Group, groupsCount),
		Client:            nil,
		IntraGroupLatency: 0,
		InterGroupLatency: 0,
		Registry:          NewObjectRegistry(),
		MovecastEnabled:   true,
		Verbose:           true,
		CrossShardPenalty: 2,
		IntraShardPenalty: 1,
		WindowSize:        100,
	}

	// Configure groups and processes
	processID := int32(0)
	for g := int32(0); g < int32(groupsCount); g++ {
		net.groups[g] = Group{
			ID:      g,
			Leader:  processID, // Initial leader is the first process in the group
			Members: make([]int32, 0, processesPerGroup),
		}

		for n := 0; n < processesPerGroup; n++ {
			net.groups[g].Members = append(net.groups[g].Members, processID)

			status := FOLLOWER
			if processID == net.groups[g].Leader {
				status = LEADER
			}

			net.processes[processID] = NewProcess(processID, g, status, net)
			processID++
		}
	}

	// Initialize persistent unfreezable anchor object for routing in each group shard
	for g := int32(0); g < int32(groupsCount); g++ {
		anchorID := fmt.Sprintf("anchor_g%d", g)
		anchorObj := NewDBObject(anchorID, fmt.Sprintf("Anchor object for group %d", g), ANCHOR_OBJECT)
		net.Registry.Register(anchorID, g, ANCHOR_OBJECT)

		// Distribute anchors to all processes in group g (local replica states)
		for _, pid := range net.groups[g].Members {
			p := net.processes[pid]
			p.LocalState[anchorID] = anchorObj
		}
	}

	// Populate synthetic objects if requested (used for unit tests backward compatibility)
	if objectsPerGroup > 0 {
		for g := int32(0); g < int32(groupsCount); g++ {
			var groupObjs []*DBObject
			for o := 0; o < objectsPerGroup; o++ {
				objID := fmt.Sprintf("g%d_obj%d", g, o)
				obj := NewDBObject(objID, fmt.Sprintf("Initial payload %s", objID), NORMAL_OBJECT)
				groupObjs = append(groupObjs, obj)
				net.Registry.Register(objID, g, NORMAL_OBJECT)
			}

			for _, pid := range net.groups[g].Members {
				p := net.processes[pid]
				for _, obj := range groupObjs {
					p.LocalState[obj.ID] = obj
				}
			}
		}
	}

	return net
}

func (n *Network) RegisterClient(c *Client) {
	n.Client = c
}

func (n *Network) IncrementMigrationCount() {
	n.mu.Lock()
	defer n.mu.Unlock()
	n.MigrationCount++
}

func (n *Network) GetMigrationCount() int {
	n.mu.Lock()
	defer n.mu.Unlock()
	return n.MigrationCount
}

func (n *Network) SetWindowSize(size int) {
	n.WindowSize = size
	for _, proc := range n.processes {
		if proc != nil {
			proc.RecentCosts = NewSlidingWindow(size)
			proc.RecentAlignments = make([]*TxAlignmentDeltas, size)
			proc.RecentAlignmentsHead = 0
			proc.RecentAlignmentsSize = 0
			proc.RecentAlignmentsCap = size
		}
	}
}

func (n *Network) GroupsCount() uint32 {
	return uint32(len(n.groups))
}

func (n *Network) GetGroupProcessCount(grp int32) int {
	return len(n.groups[grp].Members)
}

func (n *Network) GetGroupLeader(grp int32) int32 {
	return n.groups[grp].Leader
}

func (n *Network) getLatency(senderID int32, destID int32) time.Duration {
	if senderID < 0 || destID < 0 {
		return 0
	} // client communication latency = 0.
	senderGrp := n.processes[senderID].GroupID
	destGrp := n.processes[destID].GroupID
	if senderGrp == destGrp {
		return n.IntraGroupLatency
	}
	return n.InterGroupLatency
}

// Network transmission API
func (n *Network) SendToPeer(senderID int32, env Envelope, destID int32) {
	delay := n.getLatency(senderID, destID)
	if delay > 0 {
		time.AfterFunc(delay, func() {
			n.processes[destID].Inbox <- env
		})
	} else {
		//go func() { // wrapping this in a go prevents a deadlock that i got when >3 groups. probably because the channel was full? a solution could be to expand its size.
		n.processes[destID].Inbox <- env
		//}()
	}
}

func (n *Network) SendToGroup(senderID int32, env Envelope, groupID int32) {
	for _, processID := range n.groups[groupID].Members {
		n.SendToPeer(senderID, env, processID)
	}
}

func (n *Network) SendToDestGroups(senderID int32, env Envelope, destGroups []int32) {
	for _, grp := range destGroups {
		n.SendToGroup(senderID, env, grp)
	}
}

// client id is always -1.
func (n *Network) SendToClient(senderID int32, env Envelope, clientID int32) {
	if n.InterGroupLatency > 0 {
		time.AfterFunc(n.InterGroupLatency, func() {
			if n.Client != nil {
				n.Client.Inbox <- env
			}
		})
	} else {
		if n.Client != nil {
			select {
			case n.Client.Inbox <- env:
				// Successfully sent without allocating a new goroutine
			default:
				// Fallback to async goroutine if the channel is full to prevent blocking/deadlock
				go func() {
					n.Client.Inbox <- env
				}()
			}
		}
	}
}

// Multicast multicasts a transaction message from a sender (either -1 for client or process ID) to leaders of destination groups
func (n *Network) Multicast(senderID int32, msg Message) {
	env := Envelope{
		SenderID:  senderID,
		CmdType:   MULTICAST,
		Multicast: msg,
	}

	for _, grp := range msg.DestGroups {
		leader := n.groups[grp].Leader
		n.SendToPeer(senderID, env, leader)
	}
}
