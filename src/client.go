package main

import (
	"fmt"
	"math/rand"
	"sort"
	"time"
)

type TxnState struct {
	Msg           Message
	Retries       int
	RootTxnID     string
	WorkloadIndex int
}

type Client struct {
	ID              int32
	Network         *Network
	Inbox           chan Envelope
	TargetSuccesses int
	SuccessCount    int
	ErrorCount      int
	RetryCount      int
	PendingTxns     map[Pair]*TxnState
	MsgIDCounter    uint32
	DoneChan        chan struct{}
	Workload        []WorkloadTxn
	WorkloadIndex   int
	RateTPS         float64
}

func NewClient(id int32, network *Network, targetSuccesses int, workload []WorkloadTxn, rateTPS float64) *Client {
	return &Client{
		ID:              id,
		Network:         network,
		Inbox:           make(chan Envelope, 10000),
		TargetSuccesses: targetSuccesses,
		SuccessCount:    0,
		ErrorCount:      0,
		RetryCount:      0,
		PendingTxns:     make(map[Pair]*TxnState),
		MsgIDCounter:    0,
		DoneChan:        make(chan struct{}),
		Workload:        workload,
		WorkloadIndex:   0,
		RateTPS:         rateTPS,
	}
}

func (c *Client) Start() {
	// Register with network
	c.Network.RegisterClient(c)

	go c.startRateLimiter()

	// Actor loop
	for env := range c.Inbox {
		c.Dispatch(env)
		if c.SuccessCount >= c.TargetSuccesses && len(c.PendingTxns) == 0 {
			close(c.DoneChan)
			break
		}
	}
}

func (c *Client) startRateLimiter() {
	startTime := time.Now()
	sent := 0

	for {
		select {
		case <-c.DoneChan:
			return
		default:
			elapsed := time.Since(startTime)
			expected := int(elapsed.Seconds() * c.RateTPS)
			if sent < expected {
				c.Inbox <- Envelope{
					CmdType: SEND_NEW,
				}
				sent++
			} else {
				// Sleep briefly to yield thread and prevent 100% CPU spinning
				time.Sleep(100 * time.Microsecond)
			}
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
		// Resolve the destination groups and main shard at the exact moment of retrying (just-in-time)
		dests := c.resolveDestGroups(msg.Objects)
		msg.DestGroups = dests
		msg.PreferredShard = c.selectMainShard(dests)

		if state, exists := c.PendingTxns[msg.MID]; exists {
			state.Msg = msg
			c.recordClientTxnEvent("txn_submit", msg.MID.String(), state, true, dests, "")
		}

		c.Network.Multicast(-1, msg)
	case SEND_NEW:
		c.SendNewMessage()
	default:
		// Unknown client envelope, ignore
	}
}

func (c *Client) HandleDeliver(payload DeliverPayload) {
	state, exists := c.PendingTxns[payload.MID]
	if !exists {
		return
	}

	c.recordClientTxnEvent("txn_deliver", payload.MID.String(), state, false, state.Msg.DestGroups, "")

	delete(c.PendingTxns, payload.MID)
	c.SuccessCount++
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
func (c *Client) trackPendingTxn(mid Pair, msg Message, retries int, rootTxnID string, workloadIndex int) {
	c.PendingTxns[mid] = &TxnState{
		Msg:           msg,
		Retries:       retries,
		RootTxnID:     rootTxnID,
		WorkloadIndex: workloadIndex,
	}
}

func (c *Client) recordClientTxnEvent(
	eventType string,
	txnID string,
	state *TxnState,
	isRetry bool,
	destGroups []int32,
	reason string,
) {
	if c.Network.Telemetry == nil {
		return
	}
	var isRetryPtr *bool
	if eventType == "txn_submit" {
		isRetryPtr = &isRetry
	}
	c.Network.Telemetry.Record(TelemetryEvent{
		EventType:     eventType,
		TxnID:         txnID,
		RootTxnID:     state.RootTxnID,
		Attempt:       state.Retries,
		WorkloadIndex: state.WorkloadIndex,
		IsRetry:       isRetryPtr,
		Objects:       state.Msg.Objects,
		DestGroups:    destGroups,
		Reason:        reason,
		SrcGroup:      -1,
		DstGroup:      -1,
	})
}

func (c *Client) HandleClientError(payload ClientErrorPayload) {
	state, exists := c.PendingTxns[payload.MID]
	if !exists {
		return
	}

	c.recordClientTxnEvent("txn_error", payload.MID.String(), state, false, state.Msg.DestGroups, payload.Reason)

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

	// Track the retried transaction. It blocks new workload proposals until the retry wakes up and completes!
	c.trackPendingTxn(newMID, retriedMsg, state.Retries+1, state.RootTxnID, state.WorkloadIndex)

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
	jitter := rand.Intn(5)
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

// SendNewMessage proposes the next workload transaction to be executed sequentially
func (c *Client) SendNewMessage() {
	if c.SuccessCount < c.TargetSuccesses {
		if c.WorkloadIndex >= len(c.Workload) {
			return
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

		rootTxnID := mid.String()
		c.trackPendingTxn(mid, msg, 0, rootTxnID, txnIndex)
		c.recordClientTxnEvent("txn_submit", mid.String(), c.PendingTxns[mid], false, dests, "")
		c.Network.Multicast(-1, msg)
	}
}
