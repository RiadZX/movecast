package main

import (
	"fmt"
	"time"
)

// Simulation coordinates the setup, actor loops, and benchmark execution
type Simulation struct {
	Network       *Network
	Client        *Client
	actorsStarted bool
}

func NewSimulation(processesPerGroup, groupsCount, objectsPerGroup int) *Simulation {
	net := NewNetwork(processesPerGroup, groupsCount, objectsPerGroup)
	sim := &Simulation{
		Network:       net,
		Client:        nil,
		actorsStarted: false,
	}

	return sim
}

func (s *Simulation) ConfigureClient(id int32, outstanding int, targetSuccesses int, seed int64) {
	s.Client = NewClient(id, s.Network, outstanding, targetSuccesses, seed)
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

		select {
		case <-s.Client.DoneChan:
			return s.Client.SuccessCount
		case <-time.After(30 * time.Second): // Fail-safe timeout (increased to 30s for heavy loads)
			fmt.Printf("Timeout waiting for client deliveries! Completed %d of %d\n", s.Client.SuccessCount, s.Client.TargetSuccesses)
			return s.Client.SuccessCount
		}
	}
	return 0
}
