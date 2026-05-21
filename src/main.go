package main

func main() {

	sim := NewSimulation(3, 3)
	_ = sim.SendMulticast(101, []int32{0, 1}, "Txn_A: Transfer $100 from G0 to G1")
	_ = sim.SendMulticast(102, []int32{1, 2}, "Txn_B: Sync Ledger Group 1 & 2")
	_ = sim.SendMulticast(103, []int32{0, 1, 2}, "Txn_C: Global Audit Transaction")

	sim.Run(5000)
}
