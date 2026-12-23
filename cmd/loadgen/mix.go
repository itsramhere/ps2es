package main

import (
	"fmt"
	"math/rand/v2"
	"strconv"
	"strings"
)

type operation int

const (
	opInsert operation = iota
	opUpdate
	opDelete
	opReinsert // delete a row, then insert it again under the same primary key
	opDetails  // change the name or description of a category or brand
	numOperations
)

var operationNames = [numOperations]string{"insert", "update", "delete", "reinsert", "details"}

func (o operation) String() string { return operationNames[o] }

// mix holds the relative weight of each operation.
type mix [numOperations]int

// parseMix reads "insert=40,update=60". Operations that are not named get 0.
func parseMix(spec string) (mix, error) {
	var m mix
	var seen [numOperations]bool
	for _, part := range strings.Split(spec, ",") {
		name, value, ok := strings.Cut(strings.TrimSpace(part), "=")
		if !ok {
			return mix{}, fmt.Errorf("mix entry %q is not name=weight", part)
		}
		op := operation(0)
		for op < numOperations && operationNames[op] != name {
			op++
		}
		if op == numOperations {
			return mix{}, fmt.Errorf("unknown operation %q in mix", name)
		}
		if seen[op] {
			return mix{}, fmt.Errorf("operation %q appears twice in mix", name)
		}
		seen[op] = true
		weight, err := strconv.Atoi(value)
		if err != nil || weight < 0 || weight > 1_000_000 {
			return mix{}, fmt.Errorf("weight of %q must be a whole number from 0 to 1000000", name)
		}
		m[op] = weight
	}
	return m, nil
}

func (m mix) total() int {
	sum := 0
	for _, w := range m {
		sum += w
	}
	return sum
}

// pick chooses an operation in proportion to its weight. total must be > 0.
func (m mix) pick(r *rand.Rand) operation {
	n := r.IntN(m.total())
	for op, w := range m {
		if n < w {
			return operation(op)
		}
		n -= w
	}
	panic("unreachable")
}
