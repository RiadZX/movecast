package main

import (
	"fmt"
	"math/rand"
	"sort"
	"time"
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
	Rng             *rand.Rand // Local seeded RNG for deterministic workload generation
}

func NewClient(id int32, network *Network, outstanding int, targetSuccesses int, seed int64) *Client {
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
		Rng:             rand.New(rand.NewSource(seed)),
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
	case RETRY:
		c.Network.Multicast(-1, env.Multicast)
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
	fmt.Printf("[Client] Transaction %v failed with CLIENT_ERROR: %s. Retrying with updated owner mapping...\n", payload.MID, payload.Reason)

	// Re-multicast transaction with a brand new ID and resolved destination groups
	c.MsgIDCounter++
	newMID := Pair{
		Time: c.MsgIDCounter,
		ID:   c.ID,
	}

	// Dynamically resolve destination groups using the global registry for the objects
	destsMap := make(map[int32]bool)
	for _, obj := range state.Msg.Objects {
		owner := c.Network.Registry.GetOwner(obj)
		if owner != -1 {
			destsMap[owner] = true
		}
	}

	var dests []int32
	for grp := range destsMap {
		dests = append(dests, grp)
	}
	sort.Slice(dests, func(i, j int) bool { return dests[i] < dests[j] })

	retriedMsg := Message{
		MID:        newMID,
		DestGroups: dests,
		Objects:    state.Msg.Objects,
		Value:      state.Msg.Value,
	}

	// Track new state with incremented retry count
	c.PendingTxns[newMID] = &TxnState{
		Msg:     retriedMsg,
		Retries: state.Retries + 1,
	}

	// Exponential backoff: base (5ms) * 2^(retries), capped at 100ms
	backoff := 5 * (1 << uint(state.Retries))
	if backoff > 100 {
		backoff = 100
	}
	// Add random jitter (0 to 9ms)
	jitter := c.Rng.Intn(10)
	delay := time.Duration(backoff+jitter) * time.Millisecond

	fmt.Printf("[Client] Scheduling retry for transaction %v in %v (Retry attempt %d)\n", newMID, delay, state.Retries+1)

	// Send to network asynchronously after backoff delay
	time.AfterFunc(delay, func() {
		c.Inbox <- Envelope{
			CmdType:   RETRY,
			Multicast: retriedMsg,
		}
	})
}

func (c *Client) SendNewMessage() {
	c.MsgIDCounter++
	mid := Pair{
		Time: c.MsgIDCounter,
		ID:   c.ID,
	}

	// 1. Inspect registry to dynamically cluster active database objects by their current owners
	c.Network.Registry.mu.RLock()
	ownerGroups := make(map[int32][]string)
	for pair := c.Network.Registry.Owners.Oldest(); pair != nil; pair = pair.Next() {
		obj := pair.Key
		owner := pair.Value
		// Filter out anchors; clients only touch dynamic DBObjects
		t, exists := c.Network.Registry.Types.Get(obj)
		if exists && t == NORMAL_OBJECT {
			ownerGroups[owner] = append(ownerGroups[owner], obj)
		}
	}
	c.Network.Registry.mu.RUnlock()

	var activeGroups []int32
	for grp := range ownerGroups {
		activeGroups = append(activeGroups, grp)
	}

	// Sort active groups for deterministic seed-based ordering (Go map iteration is random)
	sort.Slice(activeGroups, func(i, j int) bool { return activeGroups[i] < activeGroups[j] })

	var objects []string

	// 2. Dynamically pick object sets matching local or cross-shard profiles
	if len(activeGroups) > 0 {
		// 60% chance of cross-shard transaction if at least 2 active groups exist
		isCrossShard := c.Rng.Float64() < 0.6 && len(activeGroups) >= 2
		if isCrossShard {
			// Cross-shard: select 2 random active groups (or 3 if cluster is larger)
			numGroupsToTouch := 2
			if len(activeGroups) >= 3 {
				numGroupsToTouch = 3
			}

			perm := c.Rng.Perm(len(activeGroups))
			for i := 0; i < numGroupsToTouch; i++ {
				grp := activeGroups[perm[i]]
				grpObjs := ownerGroups[grp]
				if len(grpObjs) > 0 {
					// Pick a random object from this group
					objects = append(objects, grpObjs[c.Rng.Intn(len(grpObjs))])
				}
			}
		} else {
			// Local: select 1 random active group and pick 1 object. more doesn't really matter.
			grp := activeGroups[c.Rng.Intn(len(activeGroups))]
			grpObjs := ownerGroups[grp]
			if len(grpObjs) > 0 {
				numObjs := 1
				perm := c.Rng.Perm(len(grpObjs))
				for i := 0; i < numObjs; i++ {
					objects = append(objects, grpObjs[perm[i]])
				}
			}
		}
	}

	// Fallback guard to ensure a transaction always touches at least one object
	if len(objects) == 0 {
		objects = []string{"g0_obj0"}
	}

	// 3. Resolve destination groups
	destsMap := make(map[int32]bool)
	for _, obj := range objects {
		owner := c.Network.Registry.GetOwner(obj)
		if owner != -1 {
			destsMap[owner] = true
		}
	}

	var dests []int32
	for grp := range destsMap {
		dests = append(dests, grp)
	}
	sort.Slice(dests, func(i, j int) bool { return dests[i] < dests[j] })

	payloadVal := fmt.Sprintf("Txn_%d: Read/Write objects %v", c.MsgIDCounter, objects)
	msg := Message{
		MID:        mid,
		DestGroups: dests,
		Objects:    objects,
		Value: Payload{
			Val: payloadVal,
		},
	}

	c.PendingTxns[mid] = &TxnState{
		Msg:     msg,
		Retries: 0,
	}

	c.Network.Multicast(-1, msg)
}
