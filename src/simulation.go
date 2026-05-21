package main

// Simulation coordinates the setup, test workloads, metrics, and invariant checks
type Simulation struct {
	Network      *Network
	MsgIDCounter uint32

	SentMessages []Message
}

func NewSimulation(nodesPerGroup, groupsCount int) *Simulation {
	net := NewNetwork(nodesPerGroup, groupsCount)
	sim := &Simulation{
		Network:      net,
		MsgIDCounter: 0,
		SentMessages: make([]Message, 0),
	}

	return sim
}

// Generate and multicast a message from a client
func (s *Simulation) SendMulticast(clientID int32, destGroups []int32, payloadVal string) Message {
	s.MsgIDCounter++
	msg := Message{
		MID: Pair{
			Time: s.MsgIDCounter,
			ID:   clientID,
		},
		DestGroups: destGroups,
		Value: Payload{
			Len: uint32(len(payloadVal)),
			Val: payloadVal,
		},
	}
	s.SentMessages = append(s.SentMessages, msg)
	s.Network.ClientMulticast(msg)
	return msg
}

// Run the event loop
func (s *Simulation) Run(maxEvents int) int {
	return s.Network.RunSimulation(maxEvents)
}
