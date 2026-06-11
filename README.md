# MoveCast : Multicast Protocol with Object Migration using Shard Scheduler. - Riad Zaid

This is the implementation of the simulator for WhiteBox and MoveCast atomic multicast protocols.

We utilize a python script to manage the runs `run_batch.py`. This is it's usage:
```bash
usage: run_batch.py [-h] [--runs RUNS] [--txns TXNS]
                    [--penalty PENALTY]
                    [--intra_latency INTRA_LATENCY]
                    [--inter_latency INTER_LATENCY]
                    [--sui_data SUI_DATA] [--procs PROCS]
                    [--groups GROUPS] [--window WINDOW]
                    [--output_dir OUTPUT_DIR]
                    [--max_in_flight MAX_IN_FLIGHT]
                    [--max_objects MAX_OBJECTS]
                    [--skip_whitebox]
```

The Go binary has the following flags:
```bash
Usage of ./movecast:
  -cpuprofile string
    	write cpu profile to file
  -groups int
    	Number of groups (default 3)
  -inter_latency int
    	Inter-group (between groups) latency in milliseconds (default 100)
  -inter_penalty int
    	Inter-shard (cross-shard) transaction penalty cost for ShardScheduler (default 2)
  -intra_latency int
    	Intra-group (within group) latency in milliseconds
  -intra_penalty int
    	Intra-shard transaction penalty cost for ShardScheduler (default 1)
  -max_in_flight int
    	Maximum number of concurrent in-flight transactions (0 = unlimited / rate-limited) (default 500)
  -max_objects int
    	Maximum number of distinct object buckets to keep (0 = no limit)
  -movecast
    	Enable Movecast ShardScheduler migrations (false = pure whitebox atomic multicast) (default true)
  -procs int
    	Number of processes per group (default 3)
  -sui_data string
    	Path to SUI CSV transaction dataset (default "~/data_sui_18_11/checkpoint_173448808_remapped.csv")
  -telemetry_file string
    	Path to output telemetry event log CSV file
  -txns int
    	Number of multicast transactions to send (default 600000)
  -verbose
    	Enable verbose logging of transaction events and migrations (default true)
  -window_size int
    	ShardScheduler sliding window size (default 100000)
```

You can run the go binary using:
```bash
  go run . # your flags
```

You can profile the application using the go profiler, simply specify the output file of the profile using the  -cpuprofile flag, which will also create a file to profile the memory.
To read the data, you can use the profiler:

```bash
go tool pprof -http=:8080 cpu.prof # for the webbased profiler
go tool pprof cpu.prof # for the terminal profiler
```

The implementation of White-Box is based on the original implemntation by Anatole Lefort : https://github.com/imdea-software/atomic-multicast

You will need the Sui dataset to run this.

## Plots

The plots in the report were generated using the `/py/final.ipynb` notebook.

## Commands that were used to generate the final results in the paper.

### Main results

```
./run_batch.py  --runs 5 --txns 600_000 --inter_latency 50 --intra_latency 1 --penalty 2 --window 10000 --max_in_flight 500 --max_objects 50_000 --output_dir final --groups 8 --procs 3
```

### Appendix B : objects comparison

```
./run_batch.py  --runs 5 --txns 600_000 --inter_latency 50 --intra_latency 1 --penalty 2 --window 10000 --max_in_flight 500 --max_objects 5000 --output_dir final --groups 8 --procs 3
```

```
./run_batch.py  --runs 5 --txns 600_000 --inter_latency 50 --intra_latency 1 --penalty 2 --window 10000 --max_in_flight 500 --max_objects 0 --output_dir final --groups 8 --procs 3
```

```
./run_batch.py  --runs 5 --txns 600_000 --inter_latency 50 --intra_latency 1 --penalty 2 --window 10000 --max_in_flight 500 --max_objects 300_000 --output_dir final --groups 8 --procs 3
```


### Appendix C : shard comparison

```
./run_batch.py  --runs 5 --txns 600_000 --inter_latency 50 --intra_latency 1 --penalty 2 --window 10000 --max_in_flight 500 --max_objects 50_000 --output_dir final --groups 3 --procs 3
```

```
./run_batch.py  --runs 5 --txns 600_000 --inter_latency 50 --intra_latency 1 --penalty 2 --window 10000 --max_in_flight 500 --max_objects 50_000 --output_dir final --groups 8 --procs 3
```

```
./run_batch.py  --runs 5 --txns 600_000 --inter_latency 50 --intra_latency 1 --penalty 2 --window 10000 --max_in_flight 500 --max_objects 50_000 --output_dir final --groups 16 --procs 3
```
