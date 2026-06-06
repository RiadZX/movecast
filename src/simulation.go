package main

import (
	"fmt"
)

// Simulation coordinates the setup, actor loops, and benchmark execution
type Simulation struct {
	Network       *Network
	Client        *Client
	actorsStarted bool
	Workload      []WorkloadTxn
}

func NewSimulation(processesPerGroup, groupsCount int, suiDataPath string, totalTxns int, maxObjects int) *Simulation {
	// 1. Create network with groups and process replicas (only persistent anchors generated statically)
	net := NewNetwork(processesPerGroup, groupsCount)

	// 2. Instantiate WorkloadGenerator
	wg := NewWorkloadGenerator(WorkloadConfig{
		TotalTxns:   totalTxns,
		GroupsCount: groupsCount,
		SuiDataPath: suiDataPath,
		MaxObjects:  maxObjects,
	})

	// 3. Pre-load real-world Sui transactions trace
	txns, err := wg.Generate()
	if err != nil {
		panic(fmt.Sprintf("[Simulation] failed to load SUI workload from %s: %v", suiDataPath, err))
	}

	fmt.Printf("[Simulation] Preloaded %d SUI transactions involving %d unique objects\n", len(txns), len(wg.HomeShards))

	//0 4. Distribute SUI objects dynamically based on their deterministic hashed home shards
	for objID, shard := range wg.HomeShards {
		// Register in network registry
		net.Registry.Register(objID, shard, NORMAL_OBJECT)

		// Create local replicated state on all processes belonging to that group shard
		obj := NewDBObject(objID, fmt.Sprintf("Initial SUI state for %s", objID), NORMAL_OBJECT)
		for _, pid := range net.groups[shard].Members {
			net.processes[pid].LocalState[objID] = obj
		}
	}

	sim := &Simulation{
		Network:       net,
		Client:        nil,
		actorsStarted: false,
		Workload:      txns,
	}

	return sim
}

func (s *Simulation) ConfigureClient(id int32, targetSuccesses int, rateTPS float64) {
	s.Client = NewClient(id, s.Network, targetSuccesses, s.Workload, rateTPS)
}

// StartActors starts the process goroutines if they haven't been started yet
func (s *Simulation) StartActors() {
	if s.actorsStarted {
		return
	}
	s.actorsStarted = true
	for _, proc := range s.Network.processes {
		go proc.Start()
	}
}

// Run starts actors, spawns client thread, and blocks until client completes
func (s *Simulation) Run() int {
	s.StartActors()

	if s.Client != nil {
		go s.Client.Start()

		<-s.Client.DoneChan
		return s.Client.SuccessCount
	}
	return 0
}
