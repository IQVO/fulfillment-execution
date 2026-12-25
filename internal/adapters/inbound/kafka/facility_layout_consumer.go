package kafka

import (
	"log/slog"

	"github.com/claudioed/fulfillment-execution/internal/application/usecases"
)

// FacilityLayoutConsumer keeps the local layout copy (ADR 0073: the access
// profile of each aisle, the handling unit of each slot) current from
// facility-layout's events on warehouse.facility.events. It applies four
// types (decodeFacilityLayout); the rest of that topic's Published Language
// is ignored.
//
// Delivery contract (CopyConsumer, that of ProductClassifiedConsumer):
// FetchMessage, then the CloudEvents-id claim and the guarded write in ONE
// transaction (usecases.ApplyFacilityLayoutEvent), then CommitMessages. A
// transient failure is retried on the same message with capped backoff; a
// message that is not a valid CloudEvent, or one of the four types with an
// invalid payload, is WARN-logged and committed past; any other type is
// ignored and committed past.
type FacilityLayoutConsumer = CopyConsumer[usecases.FacilityLayoutRequest]

// NewFacilityLayoutConsumer builds the consumer over a kafka-go reader in
// consumer group groupID (from FACILITY_LAYOUT_CONSUMER_GROUP; never a
// literal). A brand-new group starts at the EARLIEST offset: the copy must see
// the whole layout history, not only what is published after the first deploy.
func NewFacilityLayoutConsumer(brokers []string, topic, groupID string, apply *usecases.ApplyFacilityLayoutEvent, logger *slog.Logger) (*FacilityLayoutConsumer, error) {
	return newGroupedCopyConsumer(brokers, topic, groupID, "FACILITY_LAYOUT_CONSUMER_GROUP", logger, facilityLayoutSpec(apply))
}

// NewFacilityLayoutConsumerFromReader builds the consumer over any
// fetchCommitReader (unit tests pass a fake).
func NewFacilityLayoutConsumerFromReader(reader fetchCommitReader, topic string, apply *usecases.ApplyFacilityLayoutEvent, logger *slog.Logger) *FacilityLayoutConsumer {
	return newCopyConsumerFor(reader, topic, logger, facilityLayoutSpec(apply))
}
