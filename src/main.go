package main

import (
	"flag"
	"fmt"
	"log"
	"os"
	"runtime"
	"runtime/pprof"
	"time"
)

func main() {
	procsFlag := flag.Int("procs", 3, "Number of processes per group")
	groupsFlag := flag.Int("groups", 3, "Number of groups")
	txnsFlag := flag.Int("txns", 600000, "Number of multicast transactions to send")
	intraLatencyFlag := flag.Int("intra_latency", 0, "Intra-group (within group) latency in milliseconds")
	interLatencyFlag := flag.Int("inter_latency", 100, "Inter-group (between groups) latency in milliseconds")
	movecastFlag := flag.Bool("movecast", true, "Enable Movecast ShardScheduler migrations (false = pure whitebox atomic multicast)")
	cpuprofileFlag := flag.String("cpuprofile", "", "write cpu profile to file")
	suiDataFlag := flag.String("sui_data", "/home/rzaid/Documents/research/data_sui_18_11/checkpoint_173448808_remapped.csv", "Path to SUI CSV transaction dataset")
	verboseFlag := flag.Bool("verbose", true, "Enable verbose logging of transaction events and migrations")
	interPenaltyFlag := flag.Int("inter_penalty", 2, "Inter-shard (cross-shard) transaction penalty cost for ShardScheduler")
	intraPenaltyFlag := flag.Int("intra_penalty", 1, "Intra-shard transaction penalty cost for ShardScheduler")
	windowSizeFlag := flag.Int("window_size", 100000, "ShardScheduler sliding window size")
	telemetryFileFlag := flag.String("telemetry_file", "", "Path to output telemetry event log CSV file")
	maxInFlightFlag := flag.Int("max_in_flight", 500, "Maximum number of concurrent in-flight transactions (0 = unlimited / rate-limited)")
	maxObjectsFlag := flag.Int("max_objects", 0, "Maximum number of distinct object buckets to keep (0 = no limit)")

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
	fmt.Printf("Processes Per Group: %d\n", *procsFlag)
	fmt.Printf("Groups Count:        %d\n", *groupsFlag)
	fmt.Printf("SUI Dataset Path:    %s\n", *suiDataFlag)
	fmt.Printf("Target Successes:    %d\n", *txnsFlag)
	fmt.Printf("Intra-group Latency: %d ms\n", *intraLatencyFlag)
	fmt.Printf("Inter-group Latency: %d ms\n", *interLatencyFlag)
	fmt.Printf("Verbose Logging:     %t\n", *verboseFlag)
	fmt.Printf("Inter-shard Penalty: %d\n", *interPenaltyFlag)
	fmt.Printf("Intra-shard Penalty: %d\n", *intraPenaltyFlag)
	fmt.Printf("Sliding Window Size: %d\n", *windowSizeFlag)
	fmt.Printf("Max In-Flight:       %d\n", *maxInFlightFlag)
	fmt.Printf("Max Objects:         %d\n", *maxObjectsFlag)
	fmt.Printf("------------------------------------------------------\n")

	// Initialize trace-driven simulation using Sui dataset
	sim := NewSimulation(*procsFlag, *groupsFlag, *suiDataFlag, *txnsFlag, *maxObjectsFlag)
	sim.ConfigureClient(101, *txnsFlag)
	if sim.Client != nil {
		sim.Client.MaxInFlight = *maxInFlightFlag
	}
	sim.Network.IntraGroupLatency = time.Duration(*intraLatencyFlag) * time.Millisecond
	sim.Network.InterGroupLatency = time.Duration(*interLatencyFlag) * time.Millisecond
	sim.Network.MovecastEnabled = *movecastFlag
	sim.Network.Verbose = *verboseFlag
	sim.Network.CrossShardPenalty = *interPenaltyFlag
	sim.Network.IntraShardPenalty = *intraPenaltyFlag
	sim.Network.SetWindowSize(*windowSizeFlag)

	var tel *Telemetry
	if *telemetryFileFlag != "" {
		tel = NewTelemetry(*telemetryFileFlag)
		sim.Network.Telemetry = tel
	}

	fmt.Printf("Initial Object Distribution:\n")
	printObjectDistribution(sim.Network)
	fmt.Printf("------------------------------------------------------\n")

	fmt.Printf("Starting concurrent actor loops and real-time execution...\n")
	startTime := time.Now()

	deliveredCount := sim.Run()

	elapsed := time.Since(startTime)

	fmt.Printf("\n--- Benchmark Results ---\n")
	fmt.Printf("Mode:             %s\n", mode)
	fmt.Printf("Successful Txns:  %d / %d transactions\n", deliveredCount, *txnsFlag)
	if sim.Client != nil {
		fmt.Printf("Total Retries:    %d\n", sim.Client.RetryCount)
		if sim.Client.CompletedCount > 0 {
			avgLatency := sim.Client.TotalLatency / time.Duration(sim.Client.CompletedCount)
			fmt.Printf("Average Latency:  %v\n", avgLatency)
		}
	}
	if *movecastFlag {
		fmt.Printf("Total Migrations: %d\n", sim.Network.GetMigrationCount())
	}
	fmt.Printf("Elapsed Time:     %v\n", elapsed)
	if elapsed.Seconds() > 0 {
		throughput := float64(deliveredCount) / elapsed.Seconds()
		fmt.Printf("Throughput:       %.2f tx/sec\n", throughput)
	}
	fmt.Printf("\nPost-Migration Object Distribution:\n")
	printObjectDistribution(sim.Network)
	fmt.Printf("-------------------------\n")

	if tel != nil {
		if err := tel.SaveToCSV(); err != nil {
			fmt.Printf("Error saving telemetry: %v\n", err)
		} else {
			fmt.Printf("Telemetry successfully saved to %s\n", *telemetryFileFlag)
		}
	}

	// capture the heap into the same name but name_mem.prof
	if *cpuprofileFlag != "" {
		f, err := os.Create(*cpuprofileFlag + "_mem.prof")
		if err != nil {
			fmt.Printf("Error creating CPU profile: %v\n", err)
		}
		defer f.Close()

		// Explicitly run garbage collection to get accurate up-to-date memory stats
		runtime.GC()

		if err := pprof.WriteHeapProfile(f); err != nil {
			log.Fatal("could not write memory profile: ", err)
		}
	}
}

func printObjectDistribution(net *Network) {
	net.Registry.mu.RLock()
	defer net.Registry.mu.RUnlock()

	totalObjects := len(net.Registry.Owners)
	if totalObjects == 0 {
		fmt.Println("  No objects registered.")
		return
	}

	groupCounts := make(map[int32]int)
	for _, grp := range net.Registry.Owners {
		groupCounts[grp]++
	}

	groupsCount := int32(net.GroupsCount())
	for g := int32(0); g < groupsCount; g++ {
		count := groupCounts[g]
		percentage := (float64(count) / float64(totalObjects)) * 100
		fmt.Printf("  Group %d: %5d objects (%6.2f%%)\n", g, count, percentage)
	}
	fmt.Printf("  Total:   %5d objects\n", totalObjects)
}
