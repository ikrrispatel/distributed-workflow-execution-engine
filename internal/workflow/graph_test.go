package workflow

import (
	"testing"
	"time"
)

func task(id string, deps ...string) TaskSpec {
	return TaskSpec{ID: id, Handler: "noop", DependsOn: deps}
}

func TestTopologicalOrderAndDeterminism(t *testing.T) {
	order, err := TopologicalOrder([]TaskSpec{task("c", "a", "b"), task("b"), task("a")})
	if err != nil {
		t.Fatal(err)
	}
	got := ""
	for _, id := range order {
		got += id
	}
	if got != "abc" {
		t.Fatalf("order=%s", got)
	}
}

func TestGraphRejectsInvalidInputs(t *testing.T) {
	cases := [][]TaskSpec{{task("a", "missing")}, {task("a", "b"), task("b", "a")}, {task("a"), task("a")}, {}}
	for i, graph := range cases {
		if _, err := TopologicalOrder(graph); err == nil {
			t.Errorf("case %d accepted", i)
		}
	}
}

func TestReadyTasksSortsPriorityAndDependencies(t *testing.T) {
	now := time.Unix(100, 0)
	e := &Execution{UpdatedAt: now, Tasks: map[string]*TaskInstance{"a": NewTaskInstance("w", task("a"), now), "b": NewTaskInstance("w", TaskSpec{ID: "b", Handler: "noop", Priority: 1}, now), "c": NewTaskInstance("w", TaskSpec{ID: "c", Handler: "noop", DependsOn: []string{"a"}, Priority: 5}, now)}}
	if got := ReadyTasks(e); len(got) != 2 || got[0].ID != "b" {
		t.Fatalf("ready=%v", got)
	}
	e.Tasks["a"].State = TaskSucceeded
	if got := ReadyTasks(e); len(got) != 2 || got[0].ID != "c" {
		t.Fatalf("after completion=%v", got)
	}
}
