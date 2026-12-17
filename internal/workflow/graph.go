package workflow

import (
	"fmt"
	"sort"
)

// TopologicalOrder validates a workflow graph and returns a deterministic Kahn order.
// Construction, validation, and ordering are O(V+E), with O(V+E) auxiliary space.
func TopologicalOrder(tasks []TaskSpec) ([]string, error) {
	if len(tasks) == 0 {
		return nil, fmt.Errorf("workflow graph: empty task set")
	}
	byID := make(map[string]TaskSpec, len(tasks))
	indegree := make(map[string]int, len(tasks))
	outgoing := make(map[string][]string, len(tasks))
	for _, task := range tasks {
		if task.ID == "" {
			return nil, fmt.Errorf("workflow graph: task id is empty")
		}
		if task.Handler == "" {
			return nil, fmt.Errorf("workflow graph: task %q has empty handler", task.ID)
		}
		if _, exists := byID[task.ID]; exists {
			return nil, fmt.Errorf("workflow graph: duplicate task %q", task.ID)
		}
		byID[task.ID] = task
		indegree[task.ID] = 0
	}
	for _, task := range tasks {
		seen := map[string]bool{}
		for _, dep := range task.DependsOn {
			if _, exists := byID[dep]; !exists {
				return nil, fmt.Errorf("workflow graph: task %q depends on missing task %q", task.ID, dep)
			}
			if dep == task.ID {
				return nil, fmt.Errorf("workflow graph: task %q depends on itself", task.ID)
			}
			if seen[dep] {
				return nil, fmt.Errorf("workflow graph: task %q repeats dependency %q", task.ID, dep)
			}
			seen[dep] = true
			indegree[task.ID]++
			outgoing[dep] = append(outgoing[dep], task.ID)
		}
	}
	ready := make([]string, 0)
	for id, degree := range indegree {
		if degree == 0 {
			ready = append(ready, id)
		}
	}
	sort.Strings(ready)
	order := make([]string, 0, len(tasks))
	for len(ready) > 0 {
		id := ready[0]
		ready = ready[1:]
		order = append(order, id)
		children := outgoing[id]
		sort.Strings(children)
		for _, child := range children {
			indegree[child]--
			if indegree[child] == 0 {
				ready = append(ready, child)
				sort.Strings(ready)
			}
		}
	}
	if len(order) != len(tasks) {
		return nil, fmt.Errorf("workflow graph: cycle detected")
	}
	return order, nil
}

func ReadyTasks(e *Execution) []*TaskInstance {
	ready := make([]*TaskInstance, 0)
	for _, id := range e.SortedTaskIDs() {
		t := e.Tasks[id]
		if t.State != TaskPending && t.State != TaskReady && t.State != TaskRetryScheduled {
			continue
		}
		if t.NextRunAt.After(e.UpdatedAt) {
			continue
		}
		ok := true
		for _, dep := range t.DependsOn {
			if e.Tasks[dep].State != TaskSucceeded {
				ok = false
				break
			}
		}
		if ok {
			ready = append(ready, t)
		}
	}
	sort.SliceStable(ready, func(i, j int) bool {
		if ready[i].Priority != ready[j].Priority {
			return ready[i].Priority > ready[j].Priority
		}
		if ready[i].Deadline != nil && ready[j].Deadline != nil && !ready[i].Deadline.Equal(*ready[j].Deadline) {
			return ready[i].Deadline.Before(*ready[j].Deadline)
		}
		return ready[i].ID < ready[j].ID
	})
	return ready
}
