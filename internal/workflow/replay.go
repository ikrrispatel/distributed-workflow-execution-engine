package workflow

import (
	"encoding/json"
	"fmt"
	"sort"
)

const (
	EventWorkflowCreated   = "workflow.created"
	EventTaskReady         = "task.ready"
	EventTaskClaimed       = "task.claimed"
	EventLeaseRenewed      = "task.lease_renewed"
	EventTaskSucceeded     = "task.succeeded"
	EventTaskFailed        = "task.failed"
	EventRetryScheduled    = "task.retry_scheduled"
	EventTaskRecovered     = "task.recovered"
	EventWorkflowCancelled = "workflow.cancelled"
	EventWorkflowCompleted = "workflow.completed"
)

// Replay applies recorded transitions only. It deliberately has no handler or
// network access, so inspecting a history cannot repeat a side effect.
func Replay(events []Event) (map[string]State, error) {
	sorted := append([]Event(nil), events...)
	sort.SliceStable(sorted, func(i, j int) bool { return sorted[i].Sequence < sorted[j].Sequence })
	states := map[string]State{}
	last := int64(0)
	for _, event := range sorted {
		if event.Sequence <= last {
			return nil, fmt.Errorf("replay: non-increasing event sequence %d", event.Sequence)
		}
		last = event.Sequence
		key := event.TaskID
		if key == "" {
			key = "workflow"
		}
		to, ok := map[string]State{EventTaskReady: TaskReady, EventTaskClaimed: TaskClaimed, EventLeaseRenewed: TaskClaimed, EventTaskSucceeded: TaskSucceeded, EventTaskFailed: TaskFailed, EventRetryScheduled: TaskRetryScheduled, EventTaskRecovered: TaskReady, EventWorkflowCancelled: WorkflowCancelled, EventWorkflowCompleted: WorkflowSucceeded}[event.Type]
		if event.Type == EventWorkflowCreated {
			states["workflow"] = WorkflowPending
			continue
		}
		if !ok {
			return nil, fmt.Errorf("replay: unknown event %q", event.Type)
		}
		if previous, exists := states[key]; exists && previous != to && !ValidateTransition(previous, to) && !(previous == TaskRetryScheduled && to == TaskClaimed) {
			return nil, fmt.Errorf("replay: invalid transition %s -> %s for %s", previous, to, key)
		}
		states[key] = to
	}
	return states, nil
}

func EventPayload(v any) json.RawMessage { b, _ := json.Marshal(v); return b }
