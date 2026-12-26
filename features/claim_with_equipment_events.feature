# Derived from docs/docs/adr/0074-equipment-sessions-and-unit-status-are-copied-locally-to-grant-station-capabilities.md
# and the pinned equipment-management AsyncAPI: the grants a claim adds to a
# Station come from a local copy fed by equipment-management's CloudEvents
# (EquipmentSignedOn, EquipmentSignedOff, EquipmentAvailabilityChanged), here
# decoded by the real consumer. The producer follows the capability
# vocabulary owner: an access capability is published as "access:LIFT_HIGH",
# the very string a Task derives as its need (ADR 0072), so nothing is
# translated in between.
Feature: A sign-on to equipment lets the person at a Station claim the work that needs it
  The Station pulls work for the person checked in at it. When that person
  signs on to a unit that grants what a Task needs, the claim succeeds; when
  they sign off, when the unit leaves service, or when somebody else is at the
  Station, it does not. An event that has not arrived yet is a refusal that
  clears on retry, never a lost claim.

  Background:
    Given a running Fulfillment Execution service
    And the equipment copy is fed from equipment-management events
    And a Station "pick-01" is registered with capabilities "pick"
    And worker "worker-42" has checked in at Station "pick-01"
    And a "PICK" Task for order "order-1" at site "WH1" with a CPT 30 minutes from now requiring capabilities "pick,access:LIFT_HIGH"

  @bdd
  Scenario: A sign-on event lets the occupant claim the equipment task
    Given equipment requirements are "on"
    And equipment-management publishes that worker "worker-42" signed on to unit "RT-01" at Station "pick-01" as session "sess-1" with capabilities "access:LIFT_HIGH,equip:reach-truck,hu:pallet"
    When Station "pick-01" calls claimNext for task type "PICK"
    Then the response status is 200
    And the claimed Task is the one for order "order-1"
    And a "TaskClaimed" domain event is recorded

  @bdd
  Scenario: Another occupant at the same Station is refused
    Given equipment requirements are "on"
    And equipment-management publishes that worker "worker-42" signed on to unit "RT-01" at Station "pick-01" as session "sess-1" with capabilities "access:LIFT_HIGH"
    And Station "pick-01" checks out
    And worker "worker-43" has checked in at Station "pick-01"
    When Station "pick-01" calls claimNext for task type "PICK"
    Then the response status is 409
    And the response is a Problem Details document of type "equipment-required"
    And the problem detail names "access:LIFT_HIGH"
    And the queue depth for "PICK" is 1

  @bdd
  Scenario: A sign-off ends the grant
    Given equipment requirements are "on"
    And equipment-management publishes that worker "worker-42" signed on to unit "RT-01" at Station "pick-01" as session "sess-1" with capabilities "access:LIFT_HIGH"
    And the clock advances by 10 minutes
    And equipment-management publishes that worker "worker-42" signed off session "sess-1" on unit "RT-01" at Station "pick-01"
    When Station "pick-01" calls claimNext for task type "PICK"
    Then the response status is 409
    And the response is a Problem Details document of type "equipment-required"

  @bdd
  Scenario: A unit taken out of service while in use grants nothing
    Given equipment requirements are "on"
    And equipment-management publishes that worker "worker-42" signed on to unit "RT-01" at Station "pick-01" as session "sess-1" with capabilities "access:LIFT_HIGH"
    And equipment-management publishes that unit "RT-01" went out of service
    When Station "pick-01" calls claimNext for task type "PICK"
    Then the response status is 409
    And the response is a Problem Details document of type "equipment-required"
    And the queue depth for "PICK" is 1

  @bdd
  Scenario: A unit that is out of service but still has an open session grants nothing, and grants again once it is back
    Given equipment requirements are "on"
    And equipment-management publishes that worker "worker-42" signed on to unit "RT-01" at Station "pick-01" as session "sess-1" with capabilities "access:LIFT_HIGH"
    And equipment-management publishes that unit "RT-01" changed status to "CHARGING"
    When Station "pick-01" calls claimNext for task type "PICK"
    Then the response status is 409
    When equipment-management publishes that unit "RT-01" changed status to "IN_USE"
    And Station "pick-01" calls claimNext for task type "PICK"
    Then the response status is 200

  @bdd
  Scenario: A claim that arrives before the sign-on event is refused and succeeds once the event lands
    Given equipment requirements are "on"
    When Station "pick-01" calls claimNext for task type "PICK"
    Then the response status is 409
    And the response is a Problem Details document of type "equipment-required"
    And no "TaskClaimed" domain event is recorded
    When equipment-management publishes that worker "worker-42" signed on to unit "RT-01" at Station "pick-01" as session "sess-1" with capabilities "access:LIFT_HIGH"
    And Station "pick-01" calls claimNext for task type "PICK"
    Then the response status is 200
    And the claimed Task is the one for order "order-1"

  @bdd
  Scenario: Tomorrow's sign-on to the same unit is a new session
    Given equipment requirements are "on"
    And equipment-management publishes that worker "worker-42" signed on to unit "RT-01" at Station "pick-01" as session "sess-1" with capabilities "access:LIFT_HIGH"
    And the clock advances by 10 minutes
    And equipment-management publishes that worker "worker-42" signed off session "sess-1" on unit "RT-01" at Station "pick-01"
    And the clock advances by 1440 minutes
    When Station "pick-01" calls claimNext for task type "PICK"
    Then the response status is 409
    And the response is a Problem Details document of type "equipment-required"
    When equipment-management publishes that worker "worker-42" signed on to unit "RT-01" at Station "pick-01" as session "sess-2" with capabilities "access:LIFT_HIGH"
    And Station "pick-01" calls claimNext for task type "PICK"
    Then the response status is 200
    And the claimed Task is the one for order "order-1"

  @bdd
  Scenario: An old status re-delivered after newer events changes nothing
    Given equipment requirements are "on"
    And equipment-management publishes that worker "worker-42" signed on to unit "RT-01" at Station "pick-01" as session "sess-1" with capabilities "access:LIFT_HIGH"
    And equipment-management publishes that unit "RT-01" went out of service
    And equipment-management re-delivers an old in-use status of unit "RT-01"
    When Station "pick-01" calls claimNext for task type "PICK"
    Then the response status is 409
    And the response is a Problem Details document of type "equipment-required"

  @bdd
  Scenario: A message that is not a valid event is skipped and the copy still works
    Given equipment requirements are "on"
    And equipment-management publishes a message that is not a CloudEvent
    And equipment-management publishes that worker "worker-42" signed on to unit "RT-01" at Station "pick-01" as session "sess-1" with capabilities "access:LIFT_HIGH"
    When Station "pick-01" calls claimNext for task type "PICK"
    Then the response status is 200

  @bdd
  Scenario: A sign-on that still spells the access class in lower case is invalid and grants nothing
    Given equipment requirements are "on"
    And equipment-management publishes that worker "worker-42" signed on to unit "RT-01" at Station "pick-01" as session "sess-1" with capabilities "access:lift-high,hu:pallet"
    When Station "pick-01" calls claimNext for task type "PICK"
    Then the response status is 409
    And the response is a Problem Details document of type "equipment-required"
    And the problem detail names "access:LIFT_HIGH"

  @bdd
  Scenario: Shadow never refuses and never lets a sign-on claim work
    Given equipment requirements are "shadow"
    And equipment-management publishes that worker "worker-42" signed on to unit "RT-01" at Station "pick-01" as session "sess-1" with capabilities "access:LIFT_HIGH"
    When Station "pick-01" calls claimNext for task type "PICK"
    Then the response status is 409
    And the response is a Problem Details document of type "no-claimable-task"

  @bdd
  Scenario: With the policy off the sign-on changes nothing
    Given equipment-management publishes that worker "worker-42" signed on to unit "RT-01" at Station "pick-01" as session "sess-1" with capabilities "access:LIFT_HIGH"
    When Station "pick-01" calls claimNext for task type "PICK"
    Then the response status is 409
    And the response is a Problem Details document of type "no-claimable-task"
