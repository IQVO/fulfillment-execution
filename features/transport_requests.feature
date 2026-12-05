# Plan WCS-05b, task 8: the transport edge to material-flow-control (MFC),
# end to end over the in-memory doubles. Tasks are released through the same
# CreateTask use case the WorkReleased consumer calls, with the container the
# producer names; MFC's answers are scripted on the EquipmentCommandPort
# double, its facts arrive through the real MaterialFlowConsumer (a fake
# reader, a recording DLQ sink), and everything else is asserted through REST,
# the command outbox and the recorded domain events. "{task}" stands for the
# id the service gave the task released by the scenario (task ids are minted
# per scenario by the world's own counter, so nothing is shared between runs).
# Decisions pinned here: D4 routes, D6 facts, D7 retry per leg, D8 escalation,
# P4-R21 (every attempt is a NEW id, a rejected id is never reused).
Feature: Container transport requests to material-flow-control

  Background:
    Given a running Fulfillment Execution service

  @bdd
  Scenario: Replenishment from automated storage requests a transport
    Given the material-flow-control mode is "http"
    And a Station "RS1" is registered with capabilities "replenish"
    When a REPLENISH task for "rep-1" is released from bin "WH1-AUTO-ASRS-A1-03-07-02" to destination "WH1-FWD-01" for container "TOTE-1"
    Then the "REPLENISH" Task for order "rep-1" has status "AwaitingContainer"
    And exactly 1 transport command is queued
    And the transport command "{task}-attempt-1" is a "REQUEST" for purpose "REPLENISH" from "WH1-AUTO-ASRS-A1-00-00-S" to "WH1-FWD-01" for container "TOTE-1"
    And the transport command "{task}-attempt-1" carries the idempotency key "{task}-attempt-1"
    And no "TaskAvailable" domain event is recorded
    When Station "RS1" calls claimNext for task type "REPLENISH"
    Then the response status is 409
    And the response is a Problem Details document of type "no-claimable-task"

  @bdd
  Scenario: The container arrives and the task becomes claimable
    Given the material-flow-control mode is "http"
    And a Station "PK1" is registered with capabilities "pick"
    And product-master has declared the EACH GTIN "2345600001117" of SKU "SKU-1"
    When a goods-to-person PICK task for "order-1" is released from bin "WH1-AUTO-ASRS-A1-03-07-02" for container "TOTE-1" to station "PK1"
    And the transport dispatcher runs
    Then the "PICK" Task for order "order-1" has status "AwaitingContainer"
    When material-flow-control publishes ContainerArrivedAtStation for "{task}-attempt-1" at station "PK1"
    Then the "PICK" Task for order "order-1" has status "PENDING"
    And exactly 1 "TaskAvailable" domain events is recorded
    When Station "PK1" calls claimNext for task type "PICK"
    Then the response status is 200
    And the claimed Task is the one for order "order-1"
    When Station "PK1" scans "2345600001117" against the claimed Task
    And Station "PK1" completes the claimed Task
    Then the response status is 204
    And exactly 2 transport commands are queued
    And the transport command "{task}-attempt-2" is a "REQUEST" for purpose "RETURN" from "PK1" to "WH1-AUTO-ASRS-A1-00-00-S" for container "TOTE-1"
    And the transport command "{task}-attempt-2" carries the idempotency key "{task}-attempt-2"

  @bdd
  Scenario: A rejected request retries under a NEW id and never reuses the old one
    Given the material-flow-control mode is "http"
    And material-flow-control refuses the next request as "UNKNOWN_CONTAINER"
    When a REPLENISH task for "rep-1" is released from bin "WH1-AUTO-ASRS-A1-03-07-02" to destination "WH1-FWD-01" for container "TOTE-1"
    And the transport dispatcher runs
    Then the wire requests, in order, are "{task}-attempt-1"
    And the transport command "{task}-attempt-2" is due 30 seconds after the start
    When the transport dispatcher runs
    Then the wire requests, in order, are "{task}-attempt-1"
    When the clock advances by 30 seconds
    And the transport dispatcher runs
    Then the wire requests, in order, are "{task}-attempt-1, {task}-attempt-2"
    And the wire idempotency keys are all distinct
    And the "REPLENISH" Task for order "rep-1" has status "AwaitingContainer"
    When material-flow-control publishes TransportCompleted for "{task}-attempt-1"
    Then the "REPLENISH" Task for order "rep-1" has status "AwaitingContainer"
    And the last transport fact was skipped as "past_attempt"
    When material-flow-control publishes TransportCompleted for "{task}-attempt-2"
    Then the "REPLENISH" Task for order "rep-1" has status "PENDING"
    And the wire requests, in order, are "{task}-attempt-1, {task}-attempt-2"
    And no "TaskTransportExhausted" domain event is recorded

  @bdd
  Scenario: A destination-unreachable refusal stalls at once and escalates
    Given the material-flow-control mode is "http"
    And a Station "RS1" is registered with capabilities "replenish"
    And material-flow-control refuses the next request as "DESTINATION_UNREACHABLE"
    When a REPLENISH task for "rep-1" is released from bin "WH1-AUTO-ASRS-A1-03-07-02" to destination "WH1-FWD-01" for container "TOTE-1"
    And the transport dispatcher runs
    Then exactly 1 transport command is queued
    And the wire requests, in order, are "{task}-attempt-1"
    And exactly 1 "TaskTransportExhausted" domain events is recorded
    And the published TaskTransportExhausted is keyed by "{task}" with type "com.warehouse.wes.fulfillment-execution.task.TaskTransportExhausted" and data:
      | task_id                   | {task}                  |
      | order_ref                 | rep-1                   |
      | container_id              | TOTE-1                  |
      | attempts                  | 1                       |
      | last_transport_request_id | {task}-attempt-1        |
      | reason                    | DESTINATION_UNREACHABLE |
    And the "REPLENISH" Task for order "rep-1" has status "AwaitingContainer"
    When the clock advances by 10 minutes
    And the transport dispatcher runs
    Then the wire requests, in order, are "{task}-attempt-1"
    When Station "RS1" calls claimNext for task type "REPLENISH"
    Then the response status is 409
    And the response is a Problem Details document of type "no-claimable-task"

  @bdd
  Scenario: Attempts exhaust
    Given the material-flow-control mode is "http"
    And material-flow-control refuses the next 3 requests as "SUBSYSTEM_UNAVAILABLE"
    When a REPLENISH task for "rep-1" is released from bin "WH1-AUTO-ASRS-A1-03-07-02" to destination "WH1-FWD-01" for container "TOTE-1"
    And the transport dispatcher runs
    And the clock advances by 30 seconds
    And the transport dispatcher runs
    And the clock advances by 2 minutes
    And the transport dispatcher runs
    Then the wire requests, in order, are "{task}-attempt-1, {task}-attempt-2, {task}-attempt-3"
    And the transport commands are due at offsets "0s, 30s, 2m30s" from the start
    And the wire idempotency keys are all distinct
    And exactly 1 "TaskTransportExhausted" domain events is recorded
    And the published TaskTransportExhausted is keyed by "{task}" with type "com.warehouse.wes.fulfillment-execution.task.TaskTransportExhausted" and data:
      | attempts                  | 3                     |
      | last_transport_request_id | {task}-attempt-3      |
      | reason                    | SUBSYSTEM_UNAVAILABLE |
    When the clock advances by 30 minutes
    And the transport dispatcher runs
    And material-flow-control publishes TransportFailed for "{task}-attempt-3" with reason "SUBSYSTEM_FAULT"
    And material-flow-control publishes TransportRejected for "{task}-attempt-3" with reason "SUBSYSTEM_UNAVAILABLE"
    Then exactly 1 "TaskTransportExhausted" domain events is recorded
    And exactly 3 transport commands are queued
    And the wire requests, in order, are "{task}-attempt-1, {task}-attempt-2, {task}-attempt-3"

  @bdd
  Scenario: A fact for an unknown request id is skipped
    Given the material-flow-control mode is "http"
    When a REPLENISH task for "rep-1" is released from bin "WH1-AUTO-ASRS-A1-03-07-02" to destination "WH1-FWD-01" for container "TOTE-1"
    And material-flow-control publishes TransportCompleted for "ghost-task-attempt-1"
    Then the last transport fact was skipped as "unknown_task"
    And nothing was dead-lettered
    And the "REPLENISH" Task for order "rep-1" has status "AwaitingContainer"
    And exactly 1 transport command is queued
    And no "TaskAvailable" domain event is recorded

  @bdd
  Scenario: The mode gate
    Given the material-flow-control mode is "off"
    And a Station "RS1" is registered with capabilities "replenish"
    When a REPLENISH task for "rep-1" is released from bin "WH1-AUTO-ASRS-A1-03-07-02" to destination "WH1-FWD-01" for container "TOTE-1"
    And the transport dispatcher runs
    Then the "REPLENISH" Task for order "rep-1" has status "PENDING"
    And exactly 0 transport commands are queued
    And the wire requests, in order, are ""
    When material-flow-control publishes ContainerArrivedAtStation for "{task}-attempt-1" at station "PK1"
    Then the last transport fact was skipped as "no_transport"
    And no material-flow-control consumer is built
    When Station "RS1" calls claimNext for task type "REPLENISH"
    Then the response status is 200

  # Task 3 carry (P5b-R4): the retry budget is per leg. A pick that used all
  # three attempts on its way to the station still gets a fresh budget for the
  # RETURN, whose ids keep counting (attempt-4 to attempt-6).
  @bdd
  Scenario: The RETURN leg gets its own retry budget and keeps counting ids
    Given the material-flow-control mode is "http"
    And material-flow-control refuses the next 2 requests as "CONTAINER_BUSY"
    And a Station "PK1" is registered with capabilities "pick"
    And product-master has declared the EACH GTIN "2345600001117" of SKU "SKU-1"
    When a goods-to-person PICK task for "order-1" is released from bin "WH1-AUTO-ASRS-A1-03-07-02" for container "TOTE-1" to station "PK1"
    And the transport dispatcher runs
    And the clock advances by 30 seconds
    And the transport dispatcher runs
    And the clock advances by 2 minutes
    And the transport dispatcher runs
    And material-flow-control publishes ContainerArrivedAtStation for "{task}-attempt-3" at station "PK1"
    And Station "PK1" has claimed the next "PICK" Task
    And Station "PK1" scans "2345600001117" against the claimed Task
    And Station "PK1" completes the claimed Task
    Then the response status is 204
    And exactly 4 transport commands are queued
    When material-flow-control refuses the next 2 requests as "CONTAINER_BUSY"
    And the transport dispatcher runs
    And the clock advances by 30 seconds
    And the transport dispatcher runs
    And the clock advances by 2 minutes
    And the transport dispatcher runs
    Then the wire requests, in order, are "{task}-attempt-1, {task}-attempt-2, {task}-attempt-3, {task}-attempt-4, {task}-attempt-5, {task}-attempt-6"
    And no "TaskTransportExhausted" domain event is recorded

  # Task 3 carry: REPLENISH to a handoff completes on TransportCompleted, with
  # no arrival fact, and releases the task.
  @bdd
  Scenario: A replenishment to a handoff completes without an arrival fact
    Given the material-flow-control mode is "http"
    When a REPLENISH task for "rep-1" is released from bin "WH1-AUTO-ASRS-A1-03-07-02" to destination "WH1-HANDOFF-01" for container "TOTE-1"
    And the transport dispatcher runs
    And material-flow-control publishes TransportCompleted for "{task}-attempt-1"
    Then the "REPLENISH" Task for order "rep-1" has status "PENDING"
    And exactly 1 "TaskAvailable" domain events is recorded

  # Task 3 carry (M3/P5b-R5 mismatch kept honest): no destination, no engagement.
  @bdd
  Scenario: A replenishment without an explicit destination is not engaged
    Given the material-flow-control mode is "http"
    When a REPLENISH task for "rep-1" is released from bin "WH1-AUTO-ASRS-A1-03-07-02" with no destination for container "TOTE-1"
    Then the "REPLENISH" Task for order "rep-1" has status "PENDING"
    And exactly 0 transport commands are queued

  # Task 3/7 carry (M2): a failure after the container arrived never
  # re-requests; the saga stalls, escalates, and the task stays claimable.
  @bdd
  Scenario: A failure after arrival stalls and never re-requests
    Given the material-flow-control mode is "http"
    And a Station "PK1" is registered with capabilities "pick"
    When a goods-to-person PICK task for "order-1" is released from bin "WH1-AUTO-ASRS-A1-03-07-02" for container "TOTE-1" to station "PK1"
    And the transport dispatcher runs
    And material-flow-control publishes ContainerArrivedAtStation for "{task}-attempt-1" at station "PK1"
    And material-flow-control publishes TransportFailed for "{task}-attempt-1" with reason "SUBSYSTEM_FAULT"
    And the clock advances by 10 minutes
    And the transport dispatcher runs
    Then exactly 1 transport command is queued
    And the wire requests, in order, are "{task}-attempt-1"
    And exactly 1 "TaskTransportExhausted" domain events is recorded
    And the "PICK" Task for order "order-1" has status "PENDING"
    When Station "PK1" calls claimNext for task type "PICK"
    Then the response status is 200

  # Task 7 carry, ruling P5b-R6: a command row that cannot be dispatched (a
  # poison row) is quarantined, then closed FAILED once older than the attempt
  # deadline. The closure and TaskTransportExhausted (reason DISPATCH_FAILED)
  # are ONE unit of work, published exactly once; the task keeps waiting.
  @bdd
  Scenario: A quarantined poison command row is escalated, exactly once
    Given the material-flow-control mode is "http"
    And the transport command row of the next task cannot be dispatched
    When a REPLENISH task for "rep-1" is released from bin "WH1-AUTO-ASRS-A1-03-07-02" to destination "WH1-FWD-01" for container "TOTE-1" due in 20 minutes
    And the transport dispatcher runs
    Then the transport command "{task}-attempt-1" is "PENDING"
    When the clock advances by 6 minutes
    And the transport dispatcher runs
    Then the transport command "{task}-attempt-1" is "FAILED"
    And the wire requests, in order, are ""
    And exactly 1 "TaskTransportExhausted" domain events is recorded
    And the published TaskTransportExhausted is keyed by "{task}" with type "com.warehouse.wes.fulfillment-execution.task.TaskTransportExhausted" and data:
      | task_id                   | {task}           |
      | container_id              | TOTE-1           |
      | last_transport_request_id | {task}-attempt-1 |
      | reason                    | DISPATCH_FAILED  |
    And the "REPLENISH" Task for order "rep-1" has status "AwaitingContainer"
    When the clock advances by 20 minutes
    And the CPT-missed sweep runs
    Then 1 task was reported as CPT-missed
    When the clock advances by 60 minutes
    And the transport dispatcher runs
    Then exactly 1 "TaskTransportExhausted" domain events is recorded

  # W0.3a (plan 05b, P5b-R3 closed for PICK): the container id arrives on the
  # WorkReleased wire as pick.container_id, through the real consumer.
  @bdd
  Scenario: A released pick carrying a container id from automated storage requests a transport
    Given the material-flow-control mode is "http"
    And the goods-to-person pick station is "PK1"
    When work planning publishes a WorkReleased event "evt-pc1" with:
      | path_id            | pick-zone-a               |
      | work_unit_id       | wu-pc1                    |
      | ref                | order-pc1                 |
      | cpt_minutes        | 60                        |
      | pick.sku           | SKU-1                     |
      | pick.quantity      | 1                         |
      | pick.unit          | EACH                      |
      | pick.site_id       | WH1                       |
      | pick.from_bin      | WH1-AUTO-ASRS-A1-03-07-02 |
      | pick.container_id  | TOTE-1                    |
    Then the consumer accepts the message
    And the "PICK" Task for order "wu-pc1" has status "AwaitingContainer"
    And exactly 1 transport command is queued
    And the transport command "task-1-attempt-1" is a "REQUEST" for purpose "PICK" from "WH1-AUTO-ASRS-A1-00-00-S" to "PK1" for container "TOTE-1"

  # A pick without a container id (an old producer, a multi-tote line) behaves
  # exactly as today.
  @bdd
  Scenario: A released pick without a container id is not engaged
    Given the material-flow-control mode is "http"
    And the goods-to-person pick station is "PK1"
    When work planning publishes a WorkReleased event "evt-wu-pc2" with:
      | path_id            | pick-zone-a               |
      | work_unit_id       | wu-pc2                    |
      | ref                | order-wu-pc2                 |
      | cpt_minutes        | 60                        |
      | pick.sku           | SKU-1                     |
      | pick.quantity      | 1                         |
      | pick.unit          | EACH                      |
      | pick.site_id       | WH1                       |
      | pick.from_bin      | WH1-AUTO-ASRS-A1-03-07-02 |
    Then the consumer accepts the message
    And the "PICK" Task for order "wu-pc2" has status "PENDING"
    And exactly 0 transport commands are queued

  # MATERIAL_FLOW_CONTROL_MODE=off: a container id on the wire engages nothing.
  @bdd
  Scenario: A released pick with a container id while the mode is off is not engaged
    Given the material-flow-control mode is "off"
    And the goods-to-person pick station is "PK1"
    When work planning publishes a WorkReleased event "evt-wu-pc3" with:
      | path_id            | pick-zone-a               |
      | work_unit_id       | wu-pc3                    |
      | ref                | order-wu-pc3                 |
      | cpt_minutes        | 60                        |
      | pick.sku           | SKU-1                     |
      | pick.quantity      | 1                         |
      | pick.unit          | EACH                      |
      | pick.site_id       | WH1                       |
      | pick.from_bin      | WH1-AUTO-ASRS-A1-03-07-02 |
      | pick.container_id  | TOTE-1                    |
    Then the consumer accepts the message
    And the "PICK" Task for order "wu-pc3" has status "PENDING"
    And exactly 0 transport commands are queued
