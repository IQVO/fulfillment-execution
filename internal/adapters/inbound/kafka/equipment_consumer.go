package kafka

import (
	"log/slog"

	"github.com/claudioed/fulfillment-execution/internal/application/usecases"
)

// EquipmentConsumer keeps the local equipment copy (ADR 0074: the status and
// version of each unit, the sessions of people signed on to units) current
// from equipment-management's events on warehouse.equipment-management.events.
// It applies three types (decodeEquipment); the rest of that topic is ignored.
//
// Delivery contract (CopyConsumer, that of ProductClassifiedConsumer):
// FetchMessage, then the CloudEvents-id claim and the guarded writes in ONE
// transaction (usecases.ApplyEquipmentEvent), then CommitMessages. A transient
// failure is retried on the same message with capped backoff; a message that
// is not a valid CloudEvent, or one of the three types with an invalid
// payload, is WARN-logged and committed past; any other type is ignored and
// committed past.
type EquipmentConsumer = CopyConsumer[usecases.EquipmentRequest]

// NewEquipmentConsumer builds the consumer over a kafka-go reader in consumer
// group groupID (from EQUIPMENT_CONSUMER_GROUP; never a literal). A brand-new
// group starts at the EARLIEST offset.
func NewEquipmentConsumer(brokers []string, topic, groupID string, apply *usecases.ApplyEquipmentEvent, logger *slog.Logger) (*EquipmentConsumer, error) {
	return newGroupedCopyConsumer(brokers, topic, groupID, "EQUIPMENT_CONSUMER_GROUP", logger, equipmentSpec(apply))
}

// NewEquipmentConsumerFromReader builds the consumer over any fetchCommitReader
// (unit tests pass a fake).
func NewEquipmentConsumerFromReader(reader fetchCommitReader, topic string, apply *usecases.ApplyEquipmentEvent, logger *slog.Logger) *EquipmentConsumer {
	return newCopyConsumerFor(reader, topic, logger, equipmentSpec(apply))
}
