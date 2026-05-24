package main

import (
	"fmt"
)

type TxnState struct {
	Msg     Message
	Retries int
}

type Client struct {
	ID              int32
	Network         *Network
	Inbox           chan Envelope
	Outstanding     int
	TargetSuccesses int
	SuccessCount    int
	ErrorCount      int
	RetryCount      int
	PendingTxns     map[Pair]*TxnState
	MsgIDCounter    uint32
	DoneChan        chan struct{}
}

func NewClient(id int32, network *Network, outstanding int, targetSuccesses int) *Client {
	return &Client{
		ID:              id,
		Network:         network,
		Inbox:           make(chan Envelope, 10000),
		Outstanding:     outstanding,
		TargetSuccesses: targetSuccesses,
		SuccessCount:    0,
		ErrorCount:      0,
		RetryCount:      0,
		PendingTxns:     make(map[Pair]*TxnState),
		MsgIDCounter:    0,
		DoneChan:        make(chan struct{}),
	}
}

func (c *Client) Start() {
	// Register with network
	c.Network.RegisterClient(c)

	// Send initial pipeline
	for i := 0; i < c.Outstanding; i++ {
		// Only send if we haven't already generated all transactions needed.
		if len(c.PendingTxns)+c.SuccessCount < c.TargetSuccesses {
			c.SendNewMessage()
		}
	}

	// Actor loop
	for env := range c.Inbox {
		c.Dispatch(env) // this is where we react to the messages and either retry or send a new message on success.
		// Check if we are finished
		if c.SuccessCount >= c.TargetSuccesses && len(c.PendingTxns) == 0 {
			close(c.DoneChan)
			break
		}
	}
}

func (c *Client) Dispatch(env Envelope) {
	switch env.CmdType {
	case DELIVER:
		c.HandleDeliver(env.Deliver)
	case CLIENT_ERROR:
		c.HandleClientError(env.ClientError)
	default:
		// Unknown client envelope, ignore
	}
}

func (c *Client) HandleDeliver(payload DeliverPayload) {
	_, exists := c.PendingTxns[payload.MID]
	if !exists {
		// Duplicate or unknown delivery, ignore
		return
	}

	// Transaction successfully delivered!
	delete(c.PendingTxns, payload.MID)
	c.SuccessCount++

	// Keep pipeline full if we have more transactions to complete
	if len(c.PendingTxns)+c.SuccessCount < c.TargetSuccesses {
		c.SendNewMessage()
	}
}

func (c *Client) HandleClientError(payload ClientErrorPayload) {
	state, exists := c.PendingTxns[payload.MID]
	if !exists {
		return
	}

	// Transaction failed due to frozen state/migration. Trigger retry!
	delete(c.PendingTxns, payload.MID)
	c.ErrorCount++
	c.RetryCount++

	// Print alert
	fmt.Printf("[Client] Transaction %v failed with CLIENT_ERROR: %s. Retrying with new ID...\n", payload.MID, payload.Reason)

	// Re-multicast transaction with a brand new ID to conform to Paxos rules
	c.MsgIDCounter++
	newMID := Pair{
		Time: c.MsgIDCounter,
		ID:   c.ID,
	}

	retriedMsg := Message{
		MID:        newMID,
		DestGroups: state.Msg.DestGroups,
		Value:      state.Msg.Value,
	}

	// Track new state with incremented retry count
	c.PendingTxns[newMID] = &TxnState{
		Msg:     retriedMsg,
		Retries: state.Retries + 1,
	}

	// Send to network
	c.Network.ClientMulticast(retriedMsg)
}

func (c *Client) SendNewMessage() {
	c.MsgIDCounter++
	mid := Pair{
		Time: c.MsgIDCounter,
		ID:   c.ID,
	}

	// Select destination groups in a deterministic rotation pattern:
	// (0, 1) -> (1, 2) -> (0, 1, 2)
	var dests []int32
	switch int(c.MsgIDCounter) % 3 {
	case 0:
		dests = []int32{0, 1}
	case 1:
		dests = []int32{1, 2}
	case 2:
		dests = []int32{0, 1, 2}
	}

	payloadVal := fmt.Sprintf("Txn_%d: Content transfer", c.MsgIDCounter)
	msg := Message{
		MID:        mid,
		DestGroups: dests,
		Value: Payload{
			Len: uint32(len(payloadVal)),
			Val: payloadVal,
		},
	}

	c.PendingTxns[mid] = &TxnState{
		Msg:     msg,
		Retries: 0,
	}

	c.Network.ClientMulticast(msg)
}
