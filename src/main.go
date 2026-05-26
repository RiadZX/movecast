package main

import (
	"flag"
	"fmt"
	"log"
	"os"
	"runtime/pprof"
	"time"
)

func main() {
	procsFlag := flag.Int("procs", 3, "Number of processes per group")
	groupsFlag := flag.Int("groups", 3, "Number of groups")
	txnsFlag := flag.Int("txns", 3, "Number of multicast transactions to send")
	outstandingFlag := flag.Int("outstanding", 10, "Number of concurrent in-flight transactions")
	failureProbFlag := flag.Float64("failure_prob", 0.0, "Probability (0.0 to 1.0) of injecting a mock failure during commit delivery")
	intraLatencyFlag := flag.Int("intra_latency", 0, "Intra-group (within group) latency in milliseconds")
	interLatencyFlag := flag.Int("inter_latency", 0, "Inter-group (between groups) latency in milliseconds")
	objectsFlag := flag.Int("objects_per_group", 2, "Number of physical objects to spawn per group shard")
	seedFlag := flag.Int64("seed", 42, "Random seed for deterministic workload generation (use same seed to compare runs)")
	movecastFlag := flag.Bool("movecast", true, "Enable Movecast ShardScheduler migrations (false = pure whitebox atomic multicast)")
	cpuprofileFlag := flag.String("cpuprofile", "", "write cpu profile to file")

	flag.Parse()

	if *cpuprofileFlag != "" {
		f, err := os.Create(*cpuprofileFlag)
		if err != nil {
			log.Fatal(err)
		}
		pprof.StartCPUProfile(f)
		defer pprof.StopCPUProfile()
	}

	mode := "MOVECAST (ShardScheduler)"
	if !*movecastFlag {
		mode = "WHITEBOX (no migrations)"
	}

	fmt.Printf("--- Movecast Atomic Multicast Go Benchmark Runner ---\n")
	fmt.Printf("Mode:                %s\n", mode)
	fmt.Printf("Seed:                %d\n", *seedFlag)
	fmt.Printf("Processes Per Group: %d\n", *procsFlag)
	fmt.Printf("Groups Count:        %d\n", *groupsFlag)
	fmt.Printf("Objects Per Group:   %d\n", *objectsFlag)
	fmt.Printf("Target Successes:    %d\n", *txnsFlag)
	fmt.Printf("Outstanding Win:     %d\n", *outstandingFlag)
	fmt.Printf("Mock Failure Prob:   %.2f\n", *failureProbFlag)
	fmt.Printf("Intra-group Latency: %d ms\n", *intraLatencyFlag)
	fmt.Printf("Inter-group Latency: %d ms\n", *interLatencyFlag)
	fmt.Printf("------------------------------------------------------\n")

	sim := NewSimulation(*procsFlag, *groupsFlag, *objectsFlag)
	sim.ConfigureClient(101, *outstandingFlag, *txnsFlag, *seedFlag)
	sim.Network.MockFailureProb = *failureProbFlag
	sim.Network.IntraGroupLatency = time.Duration(*intraLatencyFlag) * time.Millisecond
	sim.Network.InterGroupLatency = time.Duration(*interLatencyFlag) * time.Millisecond
	sim.Network.MovecastEnabled = *movecastFlag

	fmt.Printf("Starting concurrent actor loops and real-time execution...\n")
	startTime := time.Now()

	// Run starts actors and blocks until client completes target successes
	deliveredCount := sim.Run()

	elapsed := time.Since(startTime)

	fmt.Printf("\n--- Benchmark Results ---\n")
	fmt.Printf("Mode:             %s\n", mode)
	fmt.Printf("Seed:             %d\n", *seedFlag)
	fmt.Printf("Successful Txns:  %d / %d transactions\n", deliveredCount, *txnsFlag)
	if sim.Client != nil {
		fmt.Printf("Total Retries:    %d\n", sim.Client.RetryCount)
	}
	fmt.Printf("Elapsed Time:     %v\n", elapsed)
	if elapsed.Seconds() > 0 {
		throughput := float64(deliveredCount) / elapsed.Seconds()
		fmt.Printf("Throughput:       %.2f tx/sec\n", throughput)
	}
	fmt.Printf("-------------------------\n")
}
