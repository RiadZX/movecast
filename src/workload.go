package main

import (
	"encoding/csv"
	"fmt"
	"hash/fnv"
	"io"
	"os"
	"strconv"
	"strings"
	"unicode"
)

type WorkloadConfig struct {
	TotalTxns   int
	GroupsCount int
	SuiDataPath string
	// MaxObjects limits the number of distinct object IDs the generator
	// will produce. If <= 0 then no limit is applied. When > 0, every
	// object is deterministically hashed into one of MaxObjects buckets.
	MaxObjects int
}

type WorkloadTxn struct {
	Objects []string
}

type WorkloadGenerator struct {
	Config     WorkloadConfig
	HomeShards map[string]int32 // Stable home shard mapping
}

func NewWorkloadGenerator(cfg WorkloadConfig) *WorkloadGenerator {
	return &WorkloadGenerator{
		Config:     cfg,
		HomeShards: make(map[string]int32),
	}
}

// GetHomeShard maps a Sui object ID to a deterministic group shard index using FNV-1a hashing
func GetHomeShard(objID string, groupsCount int) int32 {
	h := fnv.New32a()
	h.Write([]byte(objID))
	return int32(h.Sum32() % uint32(groupsCount))
}

// ParseObjectIDs parses list representations like "[1, 2, 3]" or [19] from SUI CSV
func ParseObjectIDs(s string) []string {
	var ids []string
	var current strings.Builder
	for _, r := range s {
		if unicode.IsDigit(r) {
			current.WriteRune(r)
		} else {
			if current.Len() > 0 {
				ids = append(ids, "sui_"+current.String())
				current.Reset()
			}
		}
	}
	if current.Len() > 0 {
		ids = append(ids, "sui_"+current.String())
	}
	return ids
}

// Generate loads transaction data from the Sui CSV dataset
func (wg *WorkloadGenerator) Generate() ([]WorkloadTxn, error) {
	f, err := os.Open(wg.Config.SuiDataPath)
	if err != nil {
		return nil, fmt.Errorf("failed to open SUI data at %s: %w", wg.Config.SuiDataPath, err)
	}
	defer f.Close()

	reader := csv.NewReader(f)
	header, err := reader.Read()
	if err != nil {
		return nil, fmt.Errorf("failed to read SUI header: %w", err)
	}

	// Resolve column indices
	readIdx, writeIdx := -1, -1
	for idx, col := range header {
		if col == "read_object_ids" {
			readIdx = idx
		} else if col == "written_object_ids" {
			writeIdx = idx
		}
	}

	if readIdx == -1 || writeIdx == -1 {
		return nil, fmt.Errorf("invalid SUI CSV schema: missing read/written object id columns")
	}

	var txns []WorkloadTxn

	for len(txns) < wg.Config.TotalTxns {
		row, err := reader.Read()
		if err == io.EOF {
			break
		}
		if err != nil {
			return nil, fmt.Errorf("failed reading SUI CSV row: %w", err)
		}

		reads := ParseObjectIDs(row[readIdx])
		writes := ParseObjectIDs(row[writeIdx])

		// Deduplicate objects in the single transaction
		seen := make(map[string]bool)
		var txnObjects []string
		for _, o := range append(reads, writes...) {
			if !seen[o] {
				seen[o] = true
				txnObjects = append(txnObjects, o)
			}
		}

		for _, o := range txnObjects {
			objID := o
			if wg.Config.MaxObjects > 0 {
				h := fnv.New32a()
				h.Write([]byte(o))
				remap := int(h.Sum32() % uint32(wg.Config.MaxObjects))
				objID = "bucket_" + strconv.Itoa(remap)
			}

			if _, exists := wg.HomeShards[objID]; !exists {
				wg.HomeShards[objID] = GetHomeShard(objID, wg.Config.GroupsCount)
			}
		}

		if len(txnObjects) > 0 {
			if wg.Config.MaxObjects > 0 {
				seen2 := make(map[string]bool)
				var mappedTxn []string
				for _, o := range txnObjects {
					h := fnv.New32a()
					h.Write([]byte(o))
					remap := int(h.Sum32() % uint32(wg.Config.MaxObjects))
					objID := "bucket_" + strconv.Itoa(remap)
					if !seen2[objID] {
						seen2[objID] = true
						mappedTxn = append(mappedTxn, objID)
					}
				}
				if len(mappedTxn) > 0 {
					txns = append(txns, WorkloadTxn{Objects: mappedTxn})
				}
			} else {
				txns = append(txns, WorkloadTxn{Objects: txnObjects})
			}
		}
	}

	if len(txns) == 0 {
		return nil, fmt.Errorf("no valid transactions loaded from SUI dataset")
	}

	return txns, nil
}
