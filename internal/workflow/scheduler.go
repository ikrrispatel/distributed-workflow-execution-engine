package workflow

import "time"

type Candidate struct {
	Task  *TaskInstance
	Score int64
}

// EffectiveScore combines priority with deadline urgency and aging. It is a
// bounded heuristic, not a claim of optimal scheduling.
func EffectiveScore(task *TaskInstance, now time.Time) int64 {
	score := int64(task.Priority) * 1_000_000
	if task.Deadline != nil {
		remaining := task.Deadline.Sub(now).Milliseconds()
		if remaining < 0 {
			remaining = 0
		}
		if remaining < 1_000_000 {
			score += 1_000_000 - remaining
		}
	}
	if wait := now.Sub(task.NextRunAt).Seconds(); wait > 0 {
		if wait > 1000 {
			wait = 1000
		}
		score += int64(wait)
	}
	return score
}
