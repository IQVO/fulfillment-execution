# count_tasks.feature: a blind bin count executed as a task (ADR-0081).
Feature: A released count is claimed, counted and published

  Background:
    Given a running Fulfillment Execution service
    And a Station "count-01" is registered with capabilities "count"

  @bdd
  Scenario: A bin is counted as empty
    Given work planning publishes a WorkReleased event "evt-c1" for work unit "count-ct-1" on path "count" with the "count" object {"count_task_id":"ct-1","bin":"WH1-STOR-AMB-A01-01-01-A","reason":"SHORT_PICK"}
    Then the consumer accepts the message
    Given Station "count-01" has claimed the next "COUNT" Task
    Then the claimed Task is a blind count
    When Station "count-01" completes the claimed Task
    Then the response status is 422
    And the response is a Problem Details document of type "count-confirmation-required"
    When Station "count-01" completes the claimed Task with the confirmation {"quantity":1}
    Then the response status is 422
    And the response is a Problem Details document of type "count-confirmation-required"
    When Station "count-01" completes the claimed Task with the confirmation {"countedQuantity":0,"fromBin":"WH1-STOR-AMB-A01-01-01-B"}
    Then the response status is 422
    And the response is a Problem Details document of type "invalid-count-confirmation"
    When Station "count-01" completes the claimed Task with the confirmation {"countedQuantity":0}
    Then the response status is 204
    And exactly 1 "TaskCompleted" domain event is recorded
    And the encoded TaskCompleted data contains '"count_ref":"ct-1","counted_quantity":0'

  # Default: COUNT_TASKS_MODE=off refuses the release, so no task exists.
  @bdd
  Scenario: A count release is refused while COUNT tasks are off
    Given COUNT tasks are switched off
    And work planning publishes a WorkReleased event "evt-c2" for work unit "count-ct-2" on path "count" with the "count" object {"count_task_id":"ct-2","bin":"WH1-STOR-AMB-A01-01-01-A","reason":"MANUAL"}
    Then the consumer rejects the message
    When Station "count-01" calls claimNext for task type "COUNT"
    Then the response status is 409
    And the response is a Problem Details document of type "no-claimable-task"

  # Legacy unchanged: countedQuantity is refused on any other task.
  @bdd
  Scenario: A count confirmation does not complete another task
    Given a Station "pick-01" is registered with capabilities "pick"
    And work planning publishes a WorkReleased event "evt-c3" for work unit "wu-c3" on path "pick-zone-a" without any move object
    Given Station "pick-01" has claimed the next "PICK" Task
    When Station "pick-01" completes the claimed Task with the confirmation {"countedQuantity":0}
    Then the response status is 422
    And the response is a Problem Details document of type "invalid-count-confirmation"
