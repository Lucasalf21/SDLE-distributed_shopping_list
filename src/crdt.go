package main

import (
	"encoding/json"
)

// VectorClock represents a vector clock for tracking causality
type VectorClock map[string]int64

// Compare returns -1 if vc1 < vc2, 1 if vc1 > vc2, 0 if concurrent
func (vc VectorClock) Compare(other VectorClock) int {
	lessThan := false
	greaterThan := false

	allNodes := make(map[string]bool)
	for node := range vc {
		allNodes[node] = true
	}
	for node := range other {
		allNodes[node] = true
	}

	for node := range allNodes {
		v1 := vc[node]
		v2 := other[node]

		if v1 < v2 {
			lessThan = true
		} else if v1 > v2 {
			greaterThan = true
		}
	}

	if lessThan && !greaterThan {
		return -1
	} else if greaterThan && !lessThan {
		return 1
	}
	return 0 // concurrent
}

// Merge merges two vector clocks, taking the maximum value for each node
func (vc VectorClock) Merge(other VectorClock) VectorClock {
	result := make(VectorClock)
	
	for node, count := range vc {
		result[node] = count
	}
	
	for node, count := range other {
		if result[node] < count {
			result[node] = count
		}
	}
	
	return result
}

// copy creates a deep copy of the vector clock
func (vc VectorClock) Copy() VectorClock {
	result := make(VectorClock)
	for node, count := range vc {
		result[node] = count
	}
	return result
}

// compress removes vector clock entries that are no longer needed
// this helps prevent vector clocks from growing indefinitely
func (vc VectorClock) Compress() VectorClock {
	if len(vc) <= 1 {
		return vc.Copy()
	}

	result := make(VectorClock)
	
	// Find the maximum value across all nodes
	maxValue := int64(0)
	for _, count := range vc {
		if count > maxValue {
			maxValue = count
		}
	}
	
	// Keep only entries that are close to the maximum
	// This is a simple compression strategy
	for node, count := range vc {
		if count >= maxValue-10 { // Keep recent entries
			result[node] = count
		}
	}
	
	return result
}

// Increment increments the counter for a given node
func (vc VectorClock) Increment(nodeID string) {
	vc[nodeID]++
}

// AWORSet represents an Add-Wins Observed-Remove Set
type AWORSet struct {
	Adds    map[string]VectorClock `json:"adds"`    // item -> vector clock when added
	Removes map[string]VectorClock `json:"removes"` // item -> vector clock when removed
}

// NewAWORSet creates a new AWORSet
func NewAWORSet() *AWORSet {
	return &AWORSet{
		Adds:    make(map[string]VectorClock),
		Removes: make(map[string]VectorClock),
	}
}

// Add adds an element to the set with the given vector clock
func (s *AWORSet) Add(element string, clock VectorClock) {
	s.Adds[element] = clock.Copy()
}

// Remove removes an element from the set with the given vector clock
func (s *AWORSet) Remove(element string, clock VectorClock) {
	s.Removes[element] = clock.Copy()
}

// Contains checks if an element is in the set
func (s *AWORSet) Contains(element string) bool {
	addClock, hasAdd := s.Adds[element]
	removeClock, hasRemove := s.Removes[element]

	if !hasAdd {
		return false
	}

	if !hasRemove {
		return true
	}

	// Element is in the set if add clock > remove clock (add wins)
	return addClock.Compare(removeClock) > 0 || addClock.Compare(removeClock) == 0
}

// Elements returns all elements currently in the set
func (s *AWORSet) Elements() []string {
	var elements []string
	for element := range s.Adds {
		if s.Contains(element) {
			elements = append(elements, element)
		}
	}
	return elements
}

// Merge merges another AWORSet into this one
func (s *AWORSet) Merge(other *AWORSet) {
	// Merge adds
	for element, clock := range other.Adds {
		if existingClock, exists := s.Adds[element]; exists {
			s.Adds[element] = existingClock.Merge(clock)
		} else {
			s.Adds[element] = clock.Copy()
		}
	}

	// Merge removes
	for element, clock := range other.Removes {
		if existingClock, exists := s.Removes[element]; exists {
			s.Removes[element] = existingClock.Merge(clock)
		} else {
			s.Removes[element] = clock.Copy()
		}
	}
}

// MVRegister represents a Multi-Value Register for handling concurrent writes
type MVRegister struct {
	Values map[string]VectorClock `json:"values"` // value -> vector clock
}

// NewMVRegister creates a new MVRegister
func NewMVRegister() *MVRegister {
	return &MVRegister{
		Values: make(map[string]VectorClock),
	}
}

// Set sets a value with the given vector clock
func (r *MVRegister) Set(value interface{}, clock VectorClock) error {
	// Marshal the value to JSON for storage as a string key
	valueBytes, err := json.Marshal(value)
	if err != nil {
		return err
	}
	valueStr := string(valueBytes)

	// Remove any values that are dominated by this clock
	for existingValue, existingClock := range r.Values {
		comparison := clock.Compare(existingClock)
		if comparison > 0 {
			// New clock dominates existing, remove old value
			delete(r.Values, existingValue)
		}
	}

	// Add the new value
	r.Values[valueStr] = clock.Copy()
	return nil
}

// Get returns all concurrent values
func (r *MVRegister) Get() []interface{} {
	var values []interface{}
	for valueStr := range r.Values {
		var value interface{}
		if err := json.Unmarshal([]byte(valueStr), &value); err == nil {
			values = append(values, value)
		}
	}
	return values
}

// GetSingle returns a single value (picks one arbitrarily if there are conflicts)
func (r *MVRegister) GetSingle() interface{} {
	values := r.Get()
	if len(values) > 0 {
		return values[0]
	}
	return nil
}

// Merge merges another MVRegister into this one
func (r *MVRegister) Merge(other *MVRegister) {
	// Collect all values and their clocks
	allValues := make(map[string]VectorClock)
	
	for value, clock := range r.Values {
		allValues[value] = clock.Copy()
	}
	
	for value, clock := range other.Values {
		if existingClock, exists := allValues[value]; exists {
			allValues[value] = existingClock.Merge(clock)
		} else {
			allValues[value] = clock.Copy()
		}
	}

	// Remove dominated values
	finalValues := make(map[string]VectorClock)
	for value, clock := range allValues {
		isDominated := false
		for otherValue, otherClock := range allValues {
			if value != otherValue && otherClock.Compare(clock) > 0 {
				isDominated = true
				break
			}
		}
		if !isDominated {
			finalValues[value] = clock
		}
	}

	r.Values = finalValues
}

// PNCounter represents a Positive-Negative Counter
type PNCounter struct {
	Increments map[string]int64 `json:"increments"` // nodeID -> increment count
	Decrements map[string]int64 `json:"decrements"` // nodeID -> decrement count
}

// NewPNCounter creates a new PNCounter
func NewPNCounter() *PNCounter {
	return &PNCounter{
		Increments: make(map[string]int64),
		Decrements: make(map[string]int64),
	}
}

// Increment increases the counter for a given node
func (c *PNCounter) Increment(nodeID string, amount int64) {
	c.Increments[nodeID] += amount
}

// Decrement decreases the counter for a given node
func (c *PNCounter) Decrement(nodeID string, amount int64) {
	c.Decrements[nodeID] += amount
}

// Value returns the current value of the counter
func (c *PNCounter) Value() int64 {
	var total int64
	for _, inc := range c.Increments {
		total += inc
	}
	for _, dec := range c.Decrements {
		total -= dec
	}
	return total
}

// Merge merges another PNCounter into this one
func (c *PNCounter) Merge(other *PNCounter) {
	for node, inc := range other.Increments {
		if c.Increments[node] < inc {
			c.Increments[node] = inc
		}
	}
	for node, dec := range other.Decrements {
		if c.Decrements[node] < dec {
			c.Decrements[node] = dec
		}
	}
}