# Derived from docs/docs/adr/0075-a-lease-is-released-when-the-equipment-it-needs-goes-away.md
# (and ADR 0072 decisions 8 and 9): when the equipment a leased Task needs goes
# away from its Station, because the person signed off or the unit left service,
# the Task returns to the pool in the same step that applies the equipment fact,
# and the person finds out from `409 task-not-claimed` on the next renew.
# The equipment events are decoded by the real consumer.
Feature: A lease is released when the equipment it needs goes away
  A Task that needs equipment is leased to the Station whose occupant signed on to
  it. When the occupant signs off, or the unit leaves service, the lease would
  otherwise outlive the equipment: the floor client renews it while its page is
  open. The release returns such a Task to the pool, once, and keeps every Task
  that does not depend on what was lost.

  Background:
    Given a running Fulfillment Execution service
    And the equipment copy is fed from equipment-management events
    And a Station "pick-01" is registered with capabilities "pick"
    And worker "worker-42" has checked in at Station "pick-01"
    And a "PICK" Task for order "order-1" at site "WH1" with a CPT 30 minutes from now requiring capabilities "pick,access:LIFT_HIGH"
    And equipment requirements are "on"

  @bdd
  Scenario: A sign-off returns the leased Task to the pool and another occupant with the grant can claim it
    Given equipment-management publishes that worker "worker-42" signed on to unit "RT-01" at Station "pick-01" as session "sess-1" with capabilities "access:LIFT_HIGH,equip:reach-truck,hu:pallet"
    And Station "pick-01" calls claimNext for task type "PICK"
    And the response status is 200
    And a Station "pick-02" is registered with capabilities "pick"
    And worker "worker-43" has checked in at Station "pick-02"
    And equipment-management publishes that worker "worker-43" signed on to unit "RT-02" at Station "pick-02" as session "sess-2" with capabilities "access:LIFT_HIGH"
    When equipment-management publishes that worker "worker-42" signed off session "sess-1" on unit "RT-01" at Station "pick-01"
    Then exactly 1 "TaskLeaseReleased" domain events is recorded
    And the released Task for order "order-1" carries the reason "EQUIPMENT_SIGNED_OFF"
    And a "TaskAvailable" domain event is recorded
    And the queue depth for "PICK" is 1
    When Station "pick-01" tries to renew the lease on the Task for order "order-1"
    Then the response status is 409
    And the response is a Problem Details document of type "task-not-claimed"
    When Station "pick-02" calls claimNext for task type "PICK"
    Then the response status is 200
    And the claimed Task is the one for order "order-1"
    And the claimed Task is leased to Station "pick-02"

  @bdd
  Scenario: A unit set out of service returns the leased Task to the pool
    Given equipment-management publishes that worker "worker-42" signed on to unit "RT-01" at Station "pick-01" as session "sess-1" with capabilities "access:LIFT_HIGH"
    And Station "pick-01" calls claimNext for task type "PICK"
    And the response status is 200
    When equipment-management publishes that unit "RT-01" went out of service
    Then exactly 1 "TaskLeaseReleased" domain events is recorded
    And the released Task for order "order-1" carries the reason "EQUIPMENT_UNAVAILABLE"
    And the queue depth for "PICK" is 1
    When Station "pick-01" tries to renew the lease on the Task for order "order-1"
    Then the response status is 409
    And the response is a Problem Details document of type "task-not-claimed"

  @bdd
  Scenario: A Task that needs no equipment keeps its lease when the sign-off comes
    Given a "PICK" Task for order "order-2" at site "WH1" with a CPT 40 minutes from now requiring capabilities "pick"
    And equipment-management publishes that worker "worker-42" signed on to unit "RT-01" at Station "pick-01" as session "sess-1" with capabilities "access:LIFT_HIGH"
    And Station "pick-01" calls claimNext for task type "PICK"
    And Station "pick-01" calls claimNext for task type "PICK"
    And the response status is 200
    And the queue depth for "PICK" is 0
    When equipment-management publishes that worker "worker-42" signed off session "sess-1" on unit "RT-01" at Station "pick-01"
    Then exactly 1 "TaskLeaseReleased" domain events is recorded
    And the released Task for order "order-1" carries the reason "EQUIPMENT_SIGNED_OFF"
    And the queue depth for "PICK" is 1
    When Station "pick-01" tries to renew the lease on the Task for order "order-2"
    Then the response status is 204

  @bdd
  Scenario: A Task whose need a second unit still meets keeps its lease
    Given equipment-management publishes that worker "worker-42" signed on to unit "RT-01" at Station "pick-01" as session "sess-1" with capabilities "access:LIFT_HIGH"
    And equipment-management publishes that worker "worker-42" signed on to unit "RT-02" at Station "pick-01" as session "sess-2" with capabilities "access:LIFT_HIGH,equip:order-picker"
    And Station "pick-01" calls claimNext for task type "PICK"
    And the response status is 200
    When equipment-management publishes that worker "worker-42" signed off session "sess-1" on unit "RT-01" at Station "pick-01"
    Then no "TaskLeaseReleased" domain event is recorded
    And the queue depth for "PICK" is 0
    When equipment-management publishes that worker "worker-42" signed off session "sess-2" on unit "RT-02" at Station "pick-01"
    Then exactly 1 "TaskLeaseReleased" domain events is recorded
    And the queue depth for "PICK" is 1

  @bdd
  Scenario: Shadow releases nothing and only counts what it would release
    Given equipment-management publishes that worker "worker-42" signed on to unit "RT-01" at Station "pick-01" as session "sess-1" with capabilities "access:LIFT_HIGH"
    And Station "pick-01" calls claimNext for task type "PICK"
    And the response status is 200
    And equipment requirements are "shadow"
    When equipment-management publishes that worker "worker-42" signed off session "sess-1" on unit "RT-01" at Station "pick-01"
    Then no "TaskLeaseReleased" domain event is recorded
    And the queue depth for "PICK" is 0
    And the lease release counted 0 releases and 1 would-be releases

  @bdd
  Scenario: A sign-off delivered again releases once
    Given equipment-management publishes that worker "worker-42" signed on to unit "RT-01" at Station "pick-01" as session "sess-1" with capabilities "access:LIFT_HIGH"
    And Station "pick-01" calls claimNext for task type "PICK"
    And the response status is 200
    When equipment-management publishes that worker "worker-42" signed off session "sess-1" on unit "RT-01" at Station "pick-01"
    And equipment-management delivers that sign-off again
    Then exactly 1 "TaskLeaseReleased" domain events is recorded
    And exactly 1 "TaskAvailable" domain events is recorded
    And the lease release counted 1 releases and 0 would-be releases
