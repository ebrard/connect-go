package client_test

import (
	"testing"

	"getyourguide.com/connect-go/client"
	"github.com/stretchr/testify/assert"
)

func TestSplitTask(t *testing.T) {
	tests := []struct {
		name  string
		tasks []string
		id    int
		count int
		want  []string
	}{
		{
			name:  "SingleWorkerHasAll",
			tasks: []string{"1", "2", "3", "4", "5"},
			id:    0,
			count: 1,
			want:  []string{"1", "2", "3", "4", "5"},
		},
		{
			name:  "TwoWorkersWorkerOne",
			tasks: []string{"1", "2", "3", "4", "5"},
			id:    0,
			count: 2,
			want:  []string{"1", "2"},
		},
		{
			name:  "TwoWorkersWorkerTwo",
			tasks: []string{"1", "2", "3", "4", "5"},
			id:    1,
			count: 2,
			want:  []string{"3", "4", "5"},
		},
		{
			name:  "ThreeWorkersWorkerOne",
			tasks: []string{"1", "2", "3", "4"},
			id:    0,
			count: 3,
			want:  []string{"1"},
		},
		{
			name:  "ThreeWorkersWorkerTwo",
			tasks: []string{"1", "2", "3", "4"},
			id:    1,
			count: 3,
			want:  []string{"2"},
		},
		{
			name:  "ThreeWorkersWorkerTwo",
			tasks: []string{"1", "2", "3", "4"},
			id:    2,
			count: 3,
			want:  []string{"3", "4"},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := client.SplitTask(tt.tasks, tt.id, tt.count)
			assert.ElementsMatch(t, got, tt.want)
		})
	}
}
