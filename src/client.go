package main

import (
	"fmt"
	"math/rand"
	"sort"
	"time"
)

type TxnState struct {
	Msg        Message
	Retries    int
	IsSleeping bool
}

func (c *Client) ActivePendingCount() int {
	count := 0
	for _, state := range c.PendingTxns {
		if !state.IsSleeping {
			count++
		}
	}
	return count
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
	Rng             *rand.Rand // Local seeded RNG for backoff jitter
	Workload        []WorkloadTxn
	WorkloadIndex   int
	ReadyRetries    []Message
}

func NewClient(id int32, network *Network, outstanding int, targetSuccesses int, seed int64, workload []WorkloadTxn) *Client {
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
		Workload:        workload,
		WorkloadIndex:   0,
		ReadyRetries:    make([]Message, 0),
	}
}

func (c *Client) Start() {
	// Register with network
	c.Network.RegisterClient(c)

	// Send initial pipeline
	c.Replenish()

	// Actor loop
	for env := range c.Inbox {
		c.Dispatch(env)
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
		msg := env.Multicast
		c.ReadyRetries = append(c.ReadyRetries, msg)
		c.Replenish()
	default:
		// Unknown client envelope, ignore
	}
}

func (c *Client) HandleDeliver(payload DeliverPayload) {
	_, exists := c.PendingTxns[payload.MID]
	if !exists {
		return
	}

	delete(c.PendingTxns, payload.MID)
	c.SuccessCount++

	// Replenish the pipeline immediately upon delivery to maintain maximum concurrency
	c.Replenish()
}

// resolveDestGroups queries the registry to resolve and sort the active owning shards of a set of objects
func (c *Client) resolveDestGroups(objects []string) []int32 {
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
	return dests
}

// selectMainShard returns the shard with the lowest leader load among involved shards
func (c *Client) selectMainShard(dests []int32) int32 {
	if len(dests) == 0 {
		return -1
	}

	bestShard := dests[0]
	leaderID := c.Network.GetGroupLeader(bestShard)
	bestLoad := c.Network.processes[leaderID].CurrentLoad

	for _, grp := range dests {
		lID := c.Network.GetGroupLeader(grp)
		load := c.Network.processes[lID].CurrentLoad
		if load < bestLoad || (load == bestLoad && grp < bestShard) {
			bestLoad = load
			bestShard = grp
		}
	}
	return bestShard
}

// trackPendingTxn records the transaction state in c.PendingTxns
func (c *Client) trackPendingTxn(mid Pair, msg Message, retries int, isSleeping bool) {
	c.PendingTxns[mid] = &TxnState{
		Msg:        msg,
		Retries:    retries,
		IsSleeping: isSleeping,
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

	if c.Network.Verbose {
		fmt.Printf("[Client] Transaction %v failed with CLIENT_ERROR: %s. Retrying with updated owner mapping...\n", payload.MID, payload.Reason)
	}

	// Re-multicast transaction with a brand new ID
	c.MsgIDCounter++
	newMID := Pair{
		Time: c.MsgIDCounter,
		ID:   c.ID,
	}

	retriedMsg := Message{
		MID:        newMID,
		DestGroups: nil, // Will be resolved dynamically just-in-time when waking up!
		Objects:    state.Msg.Objects,
		Value:      state.Msg.Value,
	}

	// Track the retried transaction as SLEEPING initially to free up the pipeline slot
	c.trackPendingTxn(newMID, retriedMsg, state.Retries+1, true)

	// Immediately replenish the slot that was freed up by tracking this as sleeping!
	c.Replenish()

	// Dynamically scale backoff base to match expected migration time (approx 3 * InterGroupLatency)
	baseBackoff := int(c.Network.InterGroupLatency/time.Millisecond) * 3
	if baseBackoff < 5 {
		baseBackoff = 5
	}

	backoff := baseBackoff * (1 << uint(state.Retries))
	maxBackoff := baseBackoff * 2
	if maxBackoff < 100 {
		maxBackoff = 100
	}
	if backoff > maxBackoff {
		backoff = maxBackoff
	}
	jitter := c.Rng.Intn(10)
	delay := time.Duration(backoff+jitter) * time.Millisecond

	if c.Network.Verbose {
		fmt.Printf("[Client] Scheduling retry for transaction %v in %v (Retry attempt %d)\n", newMID, delay, state.Retries+1)
	}

	time.AfterFunc(delay, func() {
		c.Inbox <- Envelope{
			CmdType:   RETRY,
			Multicast: retriedMsg,
		}
	})
}

// Replenish dispatches ready retries or new workload transactions to fill active pipeline slots up to c.Outstanding
func (c *Client) Replenish() {
	for c.ActivePendingCount() < c.Outstanding {
		// 1. Prioritize retries that are ready to run
		if len(c.ReadyRetries) > 0 {
			msg := c.ReadyRetries[0]
			c.ReadyRetries = c.ReadyRetries[1:]

			// Resolve the destination groups and main shard at the exact moment of sending/retrying
			dests := c.resolveDestGroups(msg.Objects)
			msg.DestGroups = dests
			msg.PreferredShard = c.selectMainShard(dests)

			// Update tracked pending txn so that they are consistent and marked as active
			if state, exists := c.PendingTxns[msg.MID]; exists {
				state.Msg = msg
				state.IsSleeping = false // Woken up! Active in flight again!
			}

			c.Network.Multicast(-1, msg)
			continue
		}

		// 2. Otherwise send a new workload transaction if we haven't hit the target successes yet
		if c.ActivePendingCount()+c.SuccessCount < c.TargetSuccesses {
			if c.WorkloadIndex >= len(c.Workload) {
				break
			}
			txnIndex := c.WorkloadIndex
			c.WorkloadIndex++

			c.MsgIDCounter++
			mid := Pair{
				Time: c.MsgIDCounter,
				ID:   c.ID,
			}

			workloadTxn := c.Workload[txnIndex]
			objects := workloadTxn.Objects

			dests := c.resolveDestGroups(objects)
			mainShard := c.selectMainShard(dests)

			payloadVal := fmt.Sprintf("Txn_%d: SUI transaction accessing %v", c.MsgIDCounter, objects)
			msg := Message{
				MID:            mid,
				DestGroups:     dests,
				Objects:        objects,
				PreferredShard: mainShard,
				Value: Payload{
					Val: payloadVal,
				},
			}

			c.trackPendingTxn(mid, msg, 0, false) // Mark as active (not sleeping)
			c.Network.Multicast(-1, msg)
		} else {
			// No workload and no ready retries, stop replenishing
			break
		}
	}
}
