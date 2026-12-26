# Derived from docs/docs/adr/0078-a-stations-equipment-is-readable-from-the-local-copies.md:
# GET /stations/{stationId}/equipment answers, from the local equipment copy alone,
# which units the person at a Station signed on to, which of them grant
# capabilities and the equipment capabilities the claim would match against. The
# copy is fed by the real consumer of equipment-management's CloudEvents and the
# read goes through the real router, so a client can wait on a state instead of
# retrying a claim.
Feature: A Station's equipment can be read without claiming
  The person checked in at a Station signs on to a unit; the read shows the unit,
  what it grants and what the claim would use. Another person at the same
  Station sees none of it, a unit out of service grants nothing, and with the
  policy off the copy is not read at all.

  Background:
    Given a running Fulfillment Execution service
    And the equipment copy is fed from equipment-management events
    And a Station "lift-01" is registered with capabilities "pick"
    And worker "worker-42" has checked in at Station "lift-01"

  @bdd
  Scenario: The signed-on occupant sees the unit, its grants and the effective capabilities
    Given equipment requirements are "on"
    And equipment-management publishes that worker "worker-42" signed on to unit "RT-01" at Station "lift-01" as session "sess-1" with capabilities "access:LIFT_HIGH,equip:reach-truck,hu:pallet"
    When the equipment of Station "lift-01" is read
    Then the response status is 200
    And the equipment answer names the occupant "worker-42" under policy "on"
    And the equipment answer registers the units "RT-01"
    And the equipment answer grants "access:LIFT_HIGH,equip:reach-truck,hu:pallet" from unit "RT-01"
    And the effective equipment is "access:LIFT_HIGH,equip:reach-truck,hu:pallet"
    And the equipment answer is not cacheable

  @bdd
  Scenario: Another occupant of the same Station sees none of the first one's units
    Given equipment requirements are "on"
    And equipment-management publishes that worker "worker-42" signed on to unit "RT-01" at Station "lift-01" as session "sess-1" with capabilities "access:LIFT_HIGH"
    And Station "lift-01" checks out
    And worker "worker-43" has checked in at Station "lift-01"
    When the equipment of Station "lift-01" is read
    Then the response status is 200
    And the equipment answer names the occupant "worker-43" under policy "on"
    And the equipment answer registers no unit
    And the equipment answer grants nothing
    And the effective equipment is empty

  @bdd
  Scenario: A unit out of service is registered but not granted
    Given equipment requirements are "on"
    And equipment-management publishes that worker "worker-42" signed on to unit "RT-01" at Station "lift-01" as session "sess-1" with capabilities "access:LIFT_HIGH"
    And equipment-management publishes that unit "RT-01" went out of service
    When the equipment of Station "lift-01" is read
    Then the equipment answer registers the units "RT-01"
    And the equipment answer grants nothing
    And the effective equipment is empty
    When equipment-management publishes that unit "RT-01" changed status to "IN_USE"
    And the equipment of Station "lift-01" is read
    Then the equipment answer grants "access:LIFT_HIGH" from unit "RT-01"

  @bdd
  Scenario: A sign-off removes the unit from the answer
    Given equipment requirements are "on"
    And equipment-management publishes that worker "worker-42" signed on to unit "RT-01" at Station "lift-01" as session "sess-1" with capabilities "access:LIFT_HIGH"
    And the clock advances by 10 minutes
    And equipment-management publishes that worker "worker-42" signed off session "sess-1" on unit "RT-01" at Station "lift-01"
    When the equipment of Station "lift-01" is read
    Then the equipment answer registers no unit
    And the effective equipment is empty

  @bdd
  Scenario: The read lists exactly what a claim then uses
    Given equipment requirements are "on"
    And a "PICK" Task for order "order-1" at site "WH1" with a CPT 30 minutes from now requiring capabilities "pick,access:LIFT_HIGH"
    When the equipment of Station "lift-01" is read
    Then the effective equipment is empty
    When Station "lift-01" calls claimNext for task type "PICK"
    Then the response status is 409
    When equipment-management publishes that worker "worker-42" signed on to unit "RT-01" at Station "lift-01" as session "sess-1" with capabilities "access:LIFT_HIGH"
    And the equipment of Station "lift-01" is read
    Then the effective equipment is "access:LIFT_HIGH"
    When Station "lift-01" calls claimNext for task type "PICK"
    Then the response status is 200

  @bdd
  Scenario: Nobody checked in leaves the occupant out
    Given equipment requirements are "on"
    And Station "lift-01" checks out
    When the equipment of Station "lift-01" is read
    Then the response status is 200
    And the equipment answer names no occupant

  @bdd
  Scenario: Shadow shows what on would use while the claim still matches the registered capabilities
    Given equipment requirements are "shadow"
    And equipment-management publishes that worker "worker-42" signed on to unit "RT-01" at Station "lift-01" as session "sess-1" with capabilities "access:LIFT_HIGH"
    When the equipment of Station "lift-01" is read
    Then the equipment answer names the occupant "worker-42" under policy "shadow"
    And the effective equipment is "access:LIFT_HIGH"

  @bdd
  Scenario: With the policy off the answer is empty although a sign-on exists
    Given equipment-management publishes that worker "worker-42" signed on to unit "RT-01" at Station "lift-01" as session "sess-1" with capabilities "access:LIFT_HIGH"
    When the equipment of Station "lift-01" is read
    Then the response status is 200
    And the equipment answer names the occupant "worker-42" under policy "off"
    And the equipment answer registers no unit
    And the equipment answer grants nothing
    And the effective equipment is empty

  @bdd
  Scenario: An unknown Station is the existing not-found problem
    Given equipment requirements are "on"
    When the equipment of Station "nowhere" is read
    Then the response status is 404
    And the response is a Problem Details document of type "station-not-found"
