package workflow

import (
	"fmt"
	"testing"
)

func BenchmarkTopologicalOrderChain(b *testing.B) {
	graph := make([]TaskSpec, 2000)
	for i := range graph {
		graph[i] = TaskSpec{ID: fmt.Sprintf("t-%04d", i), Handler: "noop"}
		if i > 0 {
			graph[i].DependsOn = []string{graph[i-1].ID}
		}
	}
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if _, err := TopologicalOrder(graph); err != nil {
			b.Fatal(err)
		}
	}
}
