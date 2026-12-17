package workflow

import (
	"testing"
	"time"
)

func TestReplayDoesNotExecuteHandlersAndRejectsCorruption(t *testing.T) {
	events := []Event{{Sequence: 1, Type: EventWorkflowCreated, At: time.Unix(0, 0)}, {Sequence: 2, TaskID: "a", Type: EventTaskReady, At: time.Unix(0, 0)}, {Sequence: 3, TaskID: "a", Type: EventTaskClaimed, At: time.Unix(0, 0)}, {Sequence: 4, TaskID: "a", Type: EventTaskSucceeded, At: time.Unix(0, 0)}}
	states, err := Replay(events)
	if err != nil {
		t.Fatal(err)
	}
	if states["a"] != TaskSucceeded {
		t.Fatalf("state=%v", states["a"])
	}
	events[3].Sequence = 2
	if _, err := Replay(events); err == nil {
		t.Fatal("duplicate sequence accepted")
	}
}

func TestReplayRejectsImpossibleHistory(t *testing.T) {
	if _, err := Replay([]Event{{Sequence: 1, TaskID: "a", Type: EventTaskSucceeded}}); err == nil {
		t.Fatal("history without creation accepted")
	}
	if _, err := Replay([]Event{{Sequence: 1, Type: EventWorkflowCreated}, {Sequence: 2, Type: EventWorkflowCompleted}}); err == nil {
		t.Fatal("workflow completed without task history accepted")
	}
}
