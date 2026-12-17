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
	if len(sorted) == 0 || sorted[0].Type != EventWorkflowCreated {
		return nil, fmt.Errorf("replay: history must begin with workflow.created")
	}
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
		if event.Type == EventWorkflowCreated {
			if event.TaskID != "" || states["workflow"] != "" {
				return nil, fmt.Errorf("replay: invalid workflow.created event")
			}
			states["workflow"] = WorkflowPending
			continue
		}
		if states["workflow"] == "" {
			return nil, fmt.Errorf("replay: event precedes workflow.created")
		}
		if event.Type == EventWorkflowCancelled {
			if states["workflow"].Terminal() {
				return nil, fmt.Errorf("replay: workflow cancelled after terminal state")
			}
			states["workflow"] = WorkflowCancelled
			continue
		}
		if event.Type == EventWorkflowCompleted {
			if len(states) == 1 {
				return nil, fmt.Errorf("replay: workflow completed without task history")
			}
			for taskID, state := range states {
				if taskID != "workflow" && state != TaskSucceeded {
					return nil, fmt.Errorf("replay: workflow completed before task %s succeeded", taskID)
				}
			}
			if states["workflow"].Terminal() {
				return nil, fmt.Errorf("replay: workflow completed after terminal state")
			}
			states["workflow"] = WorkflowSucceeded
			continue
		}
		if event.TaskID == "" {
			return nil, fmt.Errorf("replay: task event %q has no task id", event.Type)
		}
		to, ok := map[string]State{EventTaskReady: TaskReady, EventTaskClaimed: TaskClaimed, EventLeaseRenewed: TaskRunning, EventTaskSucceeded: TaskSucceeded, EventTaskFailed: TaskFailed, EventRetryScheduled: TaskRetryScheduled, EventTaskRecovered: TaskReady}[event.Type]
		if !ok {
			return nil, fmt.Errorf("replay: unknown event %q", event.Type)
		}
		previous, exists := states[key]
		if !exists && to != TaskReady {
			return nil, fmt.Errorf("replay: task %s starts with %s", key, to)
		}
		if exists && previous != to && !ValidateTransition(previous, to) && !(previous == TaskRetryScheduled && to == TaskClaimed) {
			return nil, fmt.Errorf("replay: invalid transition %s -> %s for %s", previous, to, key)
		}
		states[key] = to
	}
	return states, nil
}

func EventPayload(v any) json.RawMessage { b, _ := json.Marshal(v); return b }
