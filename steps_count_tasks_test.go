package main_test

import (
	"fmt"
	"strings"
)

func (w *world) countTasksAreSwitchedOff() error {
	w.w2.workConsumer.Apply.CountTasks = false
	return nil
}

// theCountIsBlind checks the claimed task's read model names no quantity
// other than the operator's own.
func (w *world) theCountIsBlind() error {
	claim := strings.ToLower(string(w.claimBody))
	if !strings.Contains(claim, `"count":{`) || strings.Contains(claim, "quantity") {
		return fmt.Errorf("claimed task is not a blind count: %s", w.claimBody)
	}
	return nil
}

func (w *world) theEncodedTaskCompletedDataContains(fragment string) error {
	if err := w.recordedEventsAreEncoded(); err != nil {
		return err
	}
	msg, err := w.lastWireMessage("TaskCompleted")
	if err != nil {
		return err
	}
	if !strings.Contains(string(msg.Value), fragment) {
		return fmt.Errorf("TaskCompleted %s does not contain %s", msg.Value, fragment)
	}
	return nil
}
