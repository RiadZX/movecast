package main

import (
	"container/heap"
	"fmt"
)

// NetworkEvent represents a message packet in transit with a scheduled delivery time
type NetworkEvent struct {
	DeliveryTime uint64 // Simulated time in microseconds
	SenderID     int32  // -1 for client
	DestID       int32  // -1 for client
	Envelope     Envelope
	Index        int
}

type eventHeap []*NetworkEvent

func (h *eventHeap) Len() int           { return len(*h) }
func (h *eventHeap) Less(i, j int) bool { return (*h)[i].DeliveryTime < (*h)[j].DeliveryTime }
func (h *eventHeap) Swap(i, j int) {

	(*h)[i], (*h)[j] = (*h)[j], (*h)[i]
	(*h)[i].Index = i
	(*h)[j].Index = j
}
func (h *eventHeap) Push(x interface{}) {
	n := len(*h)
	item := x.(*NetworkEvent)
	item.Index = n
	*h = append(*h, item)
}
func (h *eventHeap) Pop() interface{} {
	old := *h
	n := len(old)
	item := old[n-1]
	old[n-1] = nil
	item.Index = -1
	*h = old[0 : n-1]
	return item
}

// Network maintains the routing mesh, node membership, and discrete-event simulation clock
type Network struct {
	nodes            []*Node
	groups           []Group // Group ID -> Group details
	simulatedTime    uint64  // Simulated clock in microseconds
	eventQueue       eventHeap
	tracedMessages   []string
	lastDeliveryTime map[[2]int32]uint64 // senderID, destID -> last scheduled delivery time (FIFO link)

	// Latency configuration in microseconds
	IntraGroupLatency uint64
	InterGroupLatency uint64
}

func NewNetwork(nodesPerGroup int, groupsCount int) *Network {
	clusterSize := nodesPerGroup * groupsCount
	net := &Network{
		nodes:             make([]*Node, clusterSize),
		groups:            make([]Group, groupsCount),
		simulatedTime:     0,
		eventQueue:        make(eventHeap, 0),
		lastDeliveryTime:  make(map[[2]int32]uint64),
		IntraGroupLatency: 2000,  // 2ms
		InterGroupLatency: 50000, // 50ms
	}
	heap.Init(&net.eventQueue)

	// Configure groups and nodes
	nodeID := int32(0)
	for g := int32(0); g < int32(groupsCount); g++ {
		net.groups[g] = Group{
			ID:      g,
			Leader:  nodeID, // Initial leader is the first node in the group
			Members: make([]int32, 0, nodesPerGroup),
		}

		for n := 0; n < nodesPerGroup; n++ {
			net.groups[g].Members = append(net.groups[g].Members, nodeID)

			status := FOLLOWER
			if nodeID == net.groups[g].Leader {
				status = LEADER
			}

			net.nodes[nodeID] = NewNode(nodeID, g, status, net)
			nodeID++
		}
	}

	return net
}

func (n *Network) GroupsCount() uint32 {
	return uint32(len(n.groups))
}

func (n *Network) GetGroupNodeCount(grp int32) int {
	return len(n.groups[grp].Members)
}

func (n *Network) GetGroupLeader(grp int32) int32 {
	return n.groups[grp].Leader
}

// Calculate latency between two endpoints
func (n *Network) getLatency(senderID, destID int32) uint64 {
	// Client to/from Node
	if senderID == -1 || destID == -1 {
		return n.InterGroupLatency
	}

	senderGrp := n.nodes[senderID].GroupID
	destGrp := n.nodes[destID].GroupID

	latency := n.IntraGroupLatency
	if senderGrp != destGrp {
		latency = n.InterGroupLatency
	}

	return latency
}

func (n *Network) scheduleEvent(senderID, destID int32, env Envelope) {
	latency := n.getLatency(senderID, destID)
	deliveryTime := n.simulatedTime + latency

	// Enforce FIFO ordering for point-to-point links
	key := [2]int32{senderID, destID}
	if lastTime, exists := n.lastDeliveryTime[key]; exists && deliveryTime < lastTime {
		deliveryTime = lastTime + 1 // delivery must be strictly after the previous one
	}
	n.lastDeliveryTime[key] = deliveryTime

	event := &NetworkEvent{
		DeliveryTime: deliveryTime,
		SenderID:     senderID,
		DestID:       destID,
		Envelope:     env,
	}

	heap.Push(&n.eventQueue, event)
}

// Network transmission API
func (n *Network) SendToPeer(senderID int32, env Envelope, destID int32) {
	n.scheduleEvent(senderID, destID, env)
}

func (n *Network) SendToGroup(senderID int32, env Envelope, groupID int32) {
	for _, nodeID := range n.groups[groupID].Members {
		n.scheduleEvent(senderID, nodeID, env)
	}
}

func (n *Network) SendToDestGroups(senderID int32, env Envelope, destGroups []int32) {
	for _, grp := range destGroups {
		n.SendToGroup(senderID, env, grp)
	}
}

func (n *Network) SendToClient(senderID int32, env Envelope, clientID int32) {
	n.scheduleEvent(senderID, -1, env)
}

// Multicast message from client to leaders of destination groups
func (n *Network) ClientMulticast(msg Message) {
	trace := fmt.Sprintf("[Client] Multicast message MID=%v payload=%s to groups %v", msg.MID, msg.Value.Val, msg.DestGroups)
	n.tracedMessages = append(n.tracedMessages, trace)

	env := Envelope{
		SenderID:  -1,
		CmdType:   MULTICAST,
		Multicast: msg,
	}

	// White-Box Client routes MULTICAST directly to group leaders of all destination groups
	for _, grp := range msg.DestGroups {
		leader := n.groups[grp].Leader
		n.scheduleEvent(-1, leader, env)
	}
}

// Run the discrete-event simulation until queue is empty
func (n *Network) RunSimulation(maxEvents int) int {
	eventsProcessed := 0
	for n.eventQueue.Len() > 0 && eventsProcessed < maxEvents {
		event := heap.Pop(&n.eventQueue).(*NetworkEvent)
		n.simulatedTime = event.DeliveryTime
		eventsProcessed++

		// Deliver to destination node
		if event.DestID != -1 {
			destNode := n.nodes[event.DestID]

			// Trace logging
			var logMsg string
			switch event.Envelope.CmdType {
			case ACCEPT:
				logMsg = fmt.Sprintf("Node %2d receives ACCEPT from %2d (Grp=%d, LTS=%v, MID=%v)",
					event.DestID, event.SenderID, event.Envelope.Accept.Grp, event.Envelope.Accept.LTS, event.Envelope.Accept.MID)
			case ACCEPT_ACK:
				logMsg = fmt.Sprintf("Node %2d receives ACCEPT_ACK from %2d (Grp=%d, GTS=%v, MID=%v)",
					event.DestID, event.SenderID, event.Envelope.AcceptAck.Grp, event.Envelope.AcceptAck.GTS, event.Envelope.AcceptAck.MID)
			case DELIVER:
				logMsg = fmt.Sprintf("Node %2d receives DELIVER from %2d (GTS=%v, MID=%v)",
					event.DestID, event.SenderID, event.Envelope.Deliver.GTS, event.Envelope.Deliver.MID)
			case MULTICAST:
				logMsg = fmt.Sprintf("Node %2d (Leader) receives MULTICAST from Client (MID=%v)",
					event.DestID, event.Envelope.Multicast.MID)
			}
			n.tracedMessages = append(n.tracedMessages, fmt.Sprintf("[Time: %6.1fms] %s", float64(n.simulatedTime)/1000.0, logMsg))

			destNode.Dispatch(event.Envelope)
		} else {
			// Delivery back to client
			logMsg := fmt.Sprintf("Client receives DELIVER ACK from Node %2d (GTS=%v, MID=%v)",
				event.SenderID, event.Envelope.Deliver.GTS, event.Envelope.Deliver.MID)
			n.tracedMessages = append(n.tracedMessages, fmt.Sprintf("[Time: %6.1fms] %s", float64(n.simulatedTime)/1000.0, logMsg))
		}
	}
	return eventsProcessed
}

func (n *Network) SimulatedTimeMs() float64 {
	return float64(n.simulatedTime) / 1000.0
}
