package shared

import "time"

// PickShortReported is raised when a picker reports that a PICK task could not
// be picked in full (ADR 0080). RequestedQuantity is 0 when the task had no
// pick plan.
type PickShortReported struct {
	base
	TaskId            TaskId
	SKU               string
	Bin               string
	Reason            string
	PickedQuantity    int
	RequestedQuantity int
}

// NewPickShortReported builds the event of an accepted short-pick report.
func NewPickShortReported(id TaskId, at time.Time, sku, bin, reason string, picked, requested int) PickShortReported {
	return PickShortReported{
		base: base{Name: "PickShortReported", At: at}, TaskId: id,
		SKU: sku, Bin: bin, Reason: reason, PickedQuantity: picked, RequestedQuantity: requested,
	}
}
