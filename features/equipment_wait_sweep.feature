# Derived from docs/docs/adr/0077-a-task-waiting-for-equipment-nobody-holds-is-reported-once-by-a-sweep.md
# (and ADR 0072 decision 9): a Pending Task that needs equipment no usable open
# session at its site can provide is reported, once per wait episode, by a
# Clock-driven sweep, after a grace period counted from the first pass that saw
# it uncovered. The equipment events are decoded by the real consumer and the
# sweep is driven through its real route.
Feature: A task waiting for equipment nobody holds is reported once
  A Task whose need no session at its site meets cannot be claimed by anyone, and
  nothing else says why its order is late. The sweep notes the wait on the first
  pass, reports it once the grace has run, and stops when the Task is claimed or
  released.

  Background:
    Given a running Fulfillment Execution service
    And the equipment copy is fed from equipment-management events
    And a Station "pick-01" is registered with capabilities "pick"
    And worker "worker-42" has checked in at Station "pick-01"
    And a "PICK" Task for order "order-1" at site "WH1" with a CPT 30 minutes from now requiring capabilities "pick,access:LIFT_HIGH,hu:pallet"
    And equipment requirements are "on"
    And the equipment wait sweep is wired with a grace of 5 minutes

  @bdd
  Scenario: The first pass only notes the wait, the report comes once the grace has run
    When the equipment wait sweep runs
    Then the response status is 200
    And 0 tasks were reported as waiting for equipment
    And no "TaskWaitingForEquipment" domain event is recorded
    And the Task for order "order-1" is marked as waiting for equipment
    When the clock advances by 4 minutes
    And the equipment wait sweep runs
    Then 0 tasks were reported as waiting for equipment
    When the clock advances by 1 minutes
    And the equipment wait sweep runs
    Then the response status is 200
    And 1 task was reported as waiting for equipment
    And exactly 1 "TaskWaitingForEquipment" domain events is recorded
    And the waiting fact for order "order-1" names the missing capabilities "access:LIFT_HIGH,hu:pallet"
    And the waiting fact for order "order-1" is for site "WH1" and task type "PICK"
    And the equipment wait sweep counted 1 reports and 0 would-be reports

  @bdd
  Scenario: A redelivered sweep publishes nothing more
    When the equipment wait sweep runs
    And the clock advances by 5 minutes
    And the equipment wait sweep runs
    And the equipment wait sweep runs
    And the clock advances by 60 minutes
    And the equipment wait sweep runs
    Then 0 tasks were reported as waiting for equipment
    And exactly 1 "TaskWaitingForEquipment" domain events is recorded

  @bdd
  Scenario: Missing is the need minus what the site holds
    Given equipment-management publishes that worker "worker-42" signed on to unit "RT-01" at Station "pick-01" as session "sess-1" with capabilities "access:LIFT_HIGH"
    When the equipment wait sweep runs
    And the clock advances by 5 minutes
    And the equipment wait sweep runs
    Then 1 task was reported as waiting for equipment
    And the waiting fact for order "order-1" names the missing capabilities "hu:pallet"

  @bdd
  Scenario: A site whose sessions together hold every need reports nothing, the stated limit of the union
    Given equipment-management publishes that worker "worker-42" signed on to unit "RT-01" at Station "pick-01" as session "sess-1" with capabilities "access:LIFT_HIGH"
    And a Station "pick-02" is registered with capabilities "pick"
    And worker "worker-43" has checked in at Station "pick-02"
    And equipment-management publishes that worker "worker-43" signed on to unit "RT-02" at Station "pick-02" as session "sess-2" with capabilities "hu:pallet"
    When the equipment wait sweep runs
    And the clock advances by 30 minutes
    And the equipment wait sweep runs
    Then 0 tasks were reported as waiting for equipment
    And no "TaskWaitingForEquipment" domain event is recorded
    And the Task for order "order-1" is not marked as waiting for equipment

  @bdd
  Scenario: A truck that signs on during the grace restarts it
    When the equipment wait sweep runs
    And the clock advances by 3 minutes
    And equipment-management publishes that worker "worker-42" signed on to unit "RT-01" at Station "pick-01" as session "sess-1" with capabilities "access:LIFT_HIGH,hu:pallet"
    And the equipment wait sweep runs
    Then the Task for order "order-1" is not marked as waiting for equipment
    When the clock advances by 1 minutes
    And equipment-management publishes that worker "worker-42" signed off session "sess-1" on unit "RT-01" at Station "pick-01"
    And the equipment wait sweep runs
    And the clock advances by 4 minutes
    And the equipment wait sweep runs
    Then 0 tasks were reported as waiting for equipment
    When the clock advances by 1 minutes
    And the equipment wait sweep runs
    Then 1 task was reported as waiting for equipment

  @bdd
  Scenario: A truck at another site does not cover the Task
    Given a "PICK" Task for order "order-9" at site "WH2" with a CPT 30 minutes from now requiring capabilities "pick,access:LIFT_HIGH"
    And equipment-management publishes that worker "worker-42" signed on to unit "RT-01" at Station "pick-01" as session "sess-1" with capabilities "access:LIFT_HIGH,hu:pallet"
    When the equipment wait sweep runs
    And the clock advances by 5 minutes
    And the equipment wait sweep runs
    Then 1 task was reported as waiting for equipment
    And the waiting fact for order "order-9" is for site "WH2" and task type "PICK"

  @bdd
  Scenario: A Task claimed after it was reported is not reported again and its wait ends
    When the equipment wait sweep runs
    And the clock advances by 5 minutes
    And the equipment wait sweep runs
    Then 1 task was reported as waiting for equipment
    When equipment-management publishes that worker "worker-42" signed on to unit "RT-01" at Station "pick-01" as session "sess-1" with capabilities "access:LIFT_HIGH,hu:pallet"
    And Station "pick-01" calls claimNext for task type "PICK"
    Then the response status is 200
    And the Task for order "order-1" is not marked as waiting for equipment
    When the clock advances by 60 minutes
    And the equipment wait sweep runs
    Then 0 tasks were reported as waiting for equipment
    And exactly 1 "TaskWaitingForEquipment" domain events is recorded

  @bdd
  Scenario: A released Task starts a new wait episode and is reported again
    Given equipment-management publishes that worker "worker-42" signed on to unit "RT-01" at Station "pick-01" as session "sess-1" with capabilities "access:LIFT_HIGH,hu:pallet"
    And Station "pick-01" calls claimNext for task type "PICK"
    And the response status is 200
    When equipment-management publishes that worker "worker-42" signed off session "sess-1" on unit "RT-01" at Station "pick-01"
    Then exactly 1 "TaskLeaseReleased" domain events is recorded
    When the equipment wait sweep runs
    And the clock advances by 5 minutes
    And the equipment wait sweep runs
    Then 1 task was reported as waiting for equipment
    And exactly 1 "TaskWaitingForEquipment" domain events is recorded

  @bdd
  Scenario: A Task that needs no equipment is never reported
    Given a "PICK" Task for order "order-2" at site "WH1" with a CPT 40 minutes from now requiring capabilities "pick"
    When the equipment wait sweep runs
    And the clock advances by 30 minutes
    And the equipment wait sweep runs
    Then 1 task was reported as waiting for equipment
    And the Task for order "order-2" is not marked as waiting for equipment

  @bdd
  Scenario: Under shadow the sweep only counts and stores nothing
    Given equipment requirements are "shadow"
    When the equipment wait sweep runs
    And the clock advances by 30 minutes
    And the equipment wait sweep runs
    Then the response status is 200
    And 0 tasks were reported as waiting for equipment
    And no "TaskWaitingForEquipment" domain event is recorded
    And the Task for order "order-1" is not marked as waiting for equipment
    And the equipment wait sweep counted 0 reports and 2 would-be reports

  @bdd
  Scenario: With equipment requirements off the route answers like a no-op and reads nothing
    Given equipment requirements are "off"
    When the equipment wait sweep runs
    And the clock advances by 30 minutes
    And the equipment wait sweep runs
    Then the response status is 200
    And 0 tasks were reported as waiting for equipment
    And no "TaskWaitingForEquipment" domain event is recorded
    And the Task for order "order-1" is not marked as waiting for equipment

  @bdd
  Scenario: A service started without the equipment wiring answers the route with zero
    Given a running Fulfillment Execution service
    When the equipment wait sweep runs
    Then the response status is 200
    And 0 tasks were reported as waiting for equipment
