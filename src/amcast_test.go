package main

import (
	"testing"
)

func TestPairComparison(t *testing.T) {
	p1 := Pair{Time: 10, ID: 1}
	p2 := Pair{Time: 10, ID: 2}
	p3 := Pair{Time: 11, ID: 0}

	// Lexicographical ordering checks
	if !p1.Less(p2) {
		t.Errorf("Expected %v < %v", p1, p2)
	}
	if p2.Less(p1) {
		t.Errorf("Expected %v >= %v", p2, p1)
	}
	if !p2.Less(p3) {
		t.Errorf("Expected %v < %v", p2, p3)
	}
	if p3.Less(p2) {
		t.Errorf("Expected %v >= %v", p3, p2)
	}

	// Equality checks
	if !p1.Equal(Pair{Time: 10, ID: 1}) {
		t.Errorf("Expected equality for matching fields")
	}
	if p1.Equal(p2) {
		t.Errorf("Expected unequal pairs to not be Equal")
	}
}

func TestPriorityQueue(t *testing.T) {
	pq := NewPriorityQueue()

	msg1 := NewAmcastMsg(2, Message{MID: Pair{Time: 1, ID: 1}})
	msg2 := NewAmcastMsg(2, Message{MID: Pair{Time: 2, ID: 1}})
	msg3 := NewAmcastMsg(2, Message{MID: Pair{Time: 3, ID: 1}})

	pq.Push(msg2, Pair{Time: 20, ID: 2})
	pq.Push(msg1, Pair{Time: 10, ID: 1})
	pq.Push(msg3, Pair{Time: 20, ID: 1}) // Same time, lower ID

	if pq.Size() != 3 {
		t.Errorf("Expected size 3, got %d", pq.Size())
	}

	// Lowest priority should be msg1 (Time 10, ID 1)
	p := pq.LowestPriority()
	if p == nil || p.Time != 10 || p.ID != 1 {
		t.Errorf("Expected lowest priority (10, 1), got %v", p)
	}

	peek := pq.Peek()
	if peek != msg1 {
		t.Errorf("Expected peek to return msg1")
	}

	pop1 := pq.Pop()
	if pop1 != msg1 {
		t.Errorf("Expected first pop to be msg1")
	}

	// Next pop should be msg3 (Time 20, ID 1) since 1 < 2 for ID
	pop2 := pq.Pop()
	if pop2 != msg3 {
		t.Errorf("Expected second pop to be msg3, got message with MID %v", pop2.Msg.MID)
	}

	// Test Remove operation
	pq.Push(msg1, Pair{Time: 5, ID: 1})
	removed := pq.Remove(msg1)
	if !removed {
		t.Errorf("Expected Remove to return true")
	}

	peekAfterRemove := pq.Peek()
	if peekAfterRemove != msg2 {
		t.Errorf("Expected peek to return msg2 after removing msg1")
	}
}
