package workflow

import "time"

func MarkRunning(t *TaskInstance) error { return transition(t, TaskRunning) }
func MarkReady(t *TaskInstance, now time.Time) error {
	t.NextRunAt = now
	return transition(t, TaskReady)
}
func MarkCancelled(t *TaskInstance) error { return transition(t, TaskCancelled) }
