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
	seedFlag := flag.Int64("seed", 42, "Random seed for deterministic workload generation")
	movecastFlag := flag.Bool("movecast", true, "Enable Movecast ShardScheduler migrations (false = pure whitebox atomic multicast)")
	cpuprofileFlag := flag.String("cpuprofile", "", "write cpu profile to file")
	suiDataFlag := flag.String("sui_data", "/home/rzaid/Documents/research/data_sui_18_11/checkpoint_173448808_remapped.csv", "Path to SUI CSV transaction dataset")
	verboseFlag := flag.Bool("verbose", true, "Enable verbose logging of transaction events and migrations")
	interPenaltyFlag := flag.Int("inter_penalty", 2, "Inter-shard (cross-shard) transaction penalty cost for ShardScheduler")
	intraPenaltyFlag := flag.Int("intra_penalty", 1, "Intra-shard transaction penalty cost for ShardScheduler")
	windowSizeFlag := flag.Int("window_size", 100, "ShardScheduler sliding window size")

	flag.Parse()

	if *cpuprofileFlag != "" {
		f, err := os.Create(*cpuprofileFlag)
		if err != nil {
			log.Fatal(err)
		}
		pprof.StartCPUProfile(f)
		defer f.Close()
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
	fmt.Printf("SUI Dataset Path:    %s\n", *suiDataFlag)
	fmt.Printf("Target Successes:    %d\n", *txnsFlag)
	fmt.Printf("Outstanding Win:     %d\n", *outstandingFlag)
	fmt.Printf("Mock Failure Prob:   %.2f\n", *failureProbFlag)
	fmt.Printf("Intra-group Latency: %d ms\n", *intraLatencyFlag)
	fmt.Printf("Inter-group Latency: %d ms\n", *interLatencyFlag)
	fmt.Printf("Verbose Logging:     %t\n", *verboseFlag)
	fmt.Printf("Inter-shard Penalty: %d\n", *interPenaltyFlag)
	fmt.Printf("Intra-shard Penalty: %d\n", *intraPenaltyFlag)
	fmt.Printf("Sliding Window Size: %d\n", *windowSizeFlag)
	fmt.Printf("------------------------------------------------------\n")

	// Initialize trace-driven simulation using Sui dataset
	sim := NewSimulation(*procsFlag, *groupsFlag, *suiDataFlag, *txnsFlag, *seedFlag)
	sim.ConfigureClient(101, *outstandingFlag, *txnsFlag, *seedFlag)
	sim.Network.MockFailureProb = *failureProbFlag
	sim.Network.IntraGroupLatency = time.Duration(*intraLatencyFlag) * time.Millisecond
	sim.Network.InterGroupLatency = time.Duration(*interLatencyFlag) * time.Millisecond
	sim.Network.MovecastEnabled = *movecastFlag
	sim.Network.Verbose = *verboseFlag
	sim.Network.CrossShardPenalty = *interPenaltyFlag
	sim.Network.IntraShardPenalty = *intraPenaltyFlag
	sim.Network.SetWindowSize(*windowSizeFlag)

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
	if *movecastFlag {
		fmt.Printf("Total Migrations: %d\n", sim.Network.GetMigrationCount())
	}
	fmt.Printf("Elapsed Time:     %v\n", elapsed)
	if elapsed.Seconds() > 0 {
		throughput := float64(deliveredCount) / elapsed.Seconds()
		fmt.Printf("Throughput:       %.2f tx/sec\n", throughput)
	}
	fmt.Printf("-------------------------\n")
}
