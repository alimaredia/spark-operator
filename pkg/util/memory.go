/*
Copyright 2025 The Kubeflow Authors.

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/

package util

import (
	"fmt"
	"math"
	"strconv"
	"strings"

	"k8s.io/apimachinery/pkg/api/resource"
)

// sparkMemorySuffixBytes holds Spark's binary suffix multipliers; a bare number is bytes.
var sparkMemorySuffixBytes = map[byte]int64{
	'b': 1,
	'k': 1 << 10,
	'm': 1 << 20,
	'g': 1 << 30,
	't': 1 << 40,
	'p': 1 << 50,
	'e': 1 << 60,
}

// ParseSparkMemoryString parses a Java/Spark memory string such as "512m", "1g", "8G" or
// "1073741824" into a Quantity. Suffixes are binary as in Spark (1g and 1G are 1Gi), and
// a bare number is a number of bytes.
func ParseSparkMemoryString(memory string) (resource.Quantity, error) {
	if memory == "" {
		return resource.Quantity{}, fmt.Errorf("memory string cannot be empty")
	}

	lower := strings.ToLower(strings.TrimSpace(memory))
	if strings.HasSuffix(lower, "ib") {
		lower = strings.TrimSuffix(lower, "ib")
	} else if strings.HasSuffix(lower, "b") {
		lower = strings.TrimSuffix(lower, "b")
	}
	if lower == "" {
		return resource.Quantity{}, fmt.Errorf("invalid memory string %q: must have a numeric value", memory)
	}

	multiple := int64(1)
	numeric := lower
	if m, ok := sparkMemorySuffixBytes[lower[len(lower)-1]]; ok {
		multiple = m
		numeric = lower[:len(lower)-1]
	}

	value, err := strconv.ParseInt(numeric, 10, 64)
	if err != nil {
		return resource.Quantity{}, fmt.Errorf("invalid memory string %q: %v", memory, err)
	}
	if value < 0 {
		return resource.Quantity{}, fmt.Errorf("invalid memory string %q: must not be negative", memory)
	}
	if value != 0 && multiple > 1 && value > math.MaxInt64/multiple {
		return resource.Quantity{}, fmt.Errorf("invalid memory string %q: value overflows int64", memory)
	}

	return *resource.NewQuantity(value*multiple, resource.BinarySI), nil
}
