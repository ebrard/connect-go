package client

import (
	"slices"
)

func SplitTask(tasks []string, id int, count int) []string {

	buckets := make([][]string, 0)

	if id > count-1 {
		panic("worker id exceed count")
	}

	chunks := slices.Chunk(tasks, len(tasks)/count)

	for it := range chunks {
		buckets = append(buckets, it)
	}

	output := buckets[id]

	// uneven chunk, we add the extra element to the last bucket
	if len(buckets) > count && id == count-1 {
		output = append(output, buckets[id+1]...)
	}

	return output
}
