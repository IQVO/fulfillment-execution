# pick_shortage.feature: a picker reports a short pick (ADR-0080).
Feature: A short pick is reported and published

  Background:
    Given a running Fulfillment Execution service
    And a Station "pick-01" is registered with capabilities "pick"

  @bdd
  Scenario: A planned pick is reported short
    Given product-master has declared the EACH GTIN "2345600001117" of SKU "SKU-1"
    And work planning publishes a WorkReleased event "evt-sh1" for work unit "wu-sh1" on path "pick-zone-a" with the "pick" object {"sku":"SKU-1","quantity":6,"unit":"EACH","from_bin":"WH1-PCK-A01-01-01-A"}
    Then the consumer accepts the message
    Given Station "pick-01" has claimed the next "PICK" Task
    When Station "pick-01" reports the claimed Task short with {"reason":"INSUFFICIENT","pickedQuantity":4}
    Then the response status is 204
    And exactly 1 "PickShortReported" domain event is recorded
    And no "TaskCompleted" domain event is recorded
    When Station "pick-01" completes the claimed Task
    Then the response status is 409
    And the response is a Problem Details document of type "task-already-completed"

  @bdd
  Scenario: A pick without a plan is reported short with its bin and SKU
    Given work planning publishes a WorkReleased event "evt-sh2" for work unit "wu-sh2" on path "pick-zone-a" without any move object
    Then the consumer accepts the message
    Given Station "pick-01" has claimed the next "PICK" Task
    When Station "pick-01" reports the claimed Task short with {"reason":"NOT_FOUND","pickedQuantity":0}
    Then the response status is 422
    And the response is a Problem Details document of type "pick-shortage-bin-required"
    When Station "pick-01" reports the claimed Task short with {"reason":"NOT_FOUND","pickedQuantity":0,"binId":"WH1-PCK-A01-01-01-A","sku":"SKU-1"}
    Then the response status is 204
    And exactly 1 "PickShortReported" domain event is recorded

  # Legacy unchanged: a full pick still completes and publishes TaskCompleted only.
  @bdd
  Scenario: A pick without a shortage completes as before
    Given work planning publishes a WorkReleased event "evt-sh3" for work unit "wu-sh3" on path "pick-zone-a" without any move object
    Then the consumer accepts the message
    Given Station "pick-01" has claimed the next "PICK" Task
    When Station "pick-01" completes the claimed Task
    Then the response status is 204
    And exactly 1 "TaskCompleted" domain event is recorded
    And no "PickShortReported" domain event is recorded
