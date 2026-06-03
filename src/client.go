package main

import (
	"fmt"
	"sort"
	"time"
)

type TxnState struct {
	Msg           Message
	Retries       int
	RootTxnID     string
	WorkloadIndex int
	SubmitTime    time.Time
}

type WaitingTxn struct {
	State      *TxnState
	FreezeTime uint32
}

type Client struct {
	ID                  int32
	Network             *Network
	Inbox               chan Envelope
	TargetSuccesses     int
	SuccessCount        int
	ErrorCount          int
	RetryCount          int
	PendingTxns         map[Pair]*TxnState
	MsgIDCounter        uint32
	DoneChan            chan struct{}
	Workload            []WorkloadTxn
	WorkloadIndex       int
	RateTPS             float64
	CompletedFreezeTime map[string]uint32
	WaitingTxns         map[string][]WaitingTxn
	TotalLatency        time.Duration
	CompletedCount      int
	MaxInFlight         int
}

func NewClient(id int32, network *Network, targetSuccesses int, workload []WorkloadTxn, rateTPS float64) *Client {
	return &Client{
		ID:                  id,
		Network:             network,
		Inbox:               make(chan Envelope, 10000),
		TargetSuccesses:     targetSuccesses,
		SuccessCount:        0,
		ErrorCount:          0,
		RetryCount:          0,
		PendingTxns:         make(map[Pair]*TxnState),
		MsgIDCounter:        0,
		DoneChan:            make(chan struct{}),
		Workload:            workload,
		WorkloadIndex:       0,
		RateTPS:             rateTPS,
		CompletedFreezeTime: make(map[string]uint32),
		WaitingTxns:         make(map[string][]WaitingTxn),
	}
}

func (c *Client) Start() {
	// Register with network
	c.Network.RegisterClient(c)

	if c.MaxInFlight > 0 {
		limit := c.MaxInFlight
		if limit > c.TargetSuccesses {
			limit = c.TargetSuccesses
		}
		for i := 0; i < limit; i++ {
			c.SendNewMessage()
		}
	} else {
		go c.startRateLimiter()
	}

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
	case MIGRATION_COMPLETE:
		c.HandleMigrationComplete(env.MigrationComplete)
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

	c.TotalLatency += time.Since(state.SubmitTime)
	c.CompletedCount++

	delete(c.PendingTxns, payload.MID)
	c.SuccessCount++

	if c.MaxInFlight > 0 {
		c.SendNewMessage()
	}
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
func (c *Client) trackPendingTxn(mid Pair, msg Message, retries int, rootTxnID string, workloadIndex int, submitTime time.Time) {
	c.PendingTxns[mid] = &TxnState{
		Msg:           msg,
		Retries:       retries,
		RootTxnID:     rootTxnID,
		WorkloadIndex: workloadIndex,
		SubmitTime:    submitTime,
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
		fmt.Printf("[Client] Transaction %v failed with CLIENT_ERROR: %s (Frozen Object: %s, FreezeTime: %d). Retrying...\n",
			payload.MID, payload.Reason, payload.FrozenObj, payload.FreezeTime)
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
	c.trackPendingTxn(newMID, retriedMsg, state.Retries+1, state.RootTxnID, state.WorkloadIndex, state.SubmitTime)

	// Reactive Migration-Aware Retry (client-side matching of completed freeze epochs):
	completedTime := c.CompletedFreezeTime[payload.FrozenObj]
	if payload.FreezeTime <= completedTime {
		if c.Network.Verbose {
			fmt.Printf("[Client] Object %s migration completed (FreezeTime: %d <= Completed: %d). Retrying immediately.\n",
				payload.FrozenObj, payload.FreezeTime, completedTime)
		}
		c.Inbox <- Envelope{
			CmdType:   RETRY,
			Multicast: retriedMsg,
		}
	} else {
		if c.Network.Verbose {
			fmt.Printf("[Client] Object %s migration in progress (FreezeTime: %d > Completed: %d). Queueing transaction %v.\n",
				payload.FrozenObj, payload.FreezeTime, completedTime, newMID)
		}
		c.WaitingTxns[payload.FrozenObj] = append(c.WaitingTxns[payload.FrozenObj], WaitingTxn{
			State:      c.PendingTxns[newMID],
			FreezeTime: payload.FreezeTime,
		})
	}
}

func (c *Client) HandleMigrationComplete(payload MigrationCompletePayload) {
	obj := payload.ObjectID
	ft := payload.FreezeTime

	if c.Network.Verbose {
		fmt.Printf("[Client] Received MIGRATION_COMPLETE for object %s (FreezeTime: %d)\n", obj, ft)
	}

	if c.CompletedFreezeTime[obj] < ft {
		c.CompletedFreezeTime[obj] = ft
	}

	// Find any transactions waiting on this object with FreezeTime <= ft
	var stillWaiting []WaitingTxn
	var toWake []*TxnState

	for _, w := range c.WaitingTxns[obj] {
		if w.FreezeTime <= ft {
			toWake = append(toWake, w.State)
		} else {
			stillWaiting = append(stillWaiting, w)
		}
	}

	if len(stillWaiting) == 0 {
		delete(c.WaitingTxns, obj)
	} else {
		c.WaitingTxns[obj] = stillWaiting
	}

	// Wake up / retry
	for _, state := range toWake {
		if c.Network.Verbose {
			fmt.Printf("[Client] Waking up and retrying transaction %v after migration of %s completed.\n", state.Msg.MID, obj)
		}
		c.Inbox <- Envelope{
			CmdType:   RETRY,
			Multicast: state.Msg,
		}
	}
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
		c.trackPendingTxn(mid, msg, 0, rootTxnID, txnIndex, time.Now())
		c.recordClientTxnEvent("txn_submit", mid.String(), c.PendingTxns[mid], false, dests, "")
		c.Network.Multicast(-1, msg)
	}
}
