# Derived from docs/docs/adr/0074-equipment-sessions-and-unit-status-are-copied-locally-to-grant-station-capabilities.md
# and docs/docs/adr/0072-tasks-need-equipment-derived-at-creation-matched-at-claim.md: the whole path, with no
# hand-written capability on either side. facility-layout's access class decides what a released Task needs
# ("access:LIFT_HIGH", derived at creation); equipment-management publishes what a unit grants ("access:LIFT_HIGH",
# the vocabulary owner's class token, nothing translated); the claim matches the one against the other.
Feature: A published grant satisfies a derived need
  A Task released at a high level derives the access need from the aisle's profile. A person who signs on to a unit
  whose published capabilities include that very class can claim it; a sign-on that does not carry it cannot.

  Background:
    Given a running Fulfillment Execution service
    And facility-layout has declared aisle "WH1-STOR-AMB-A07" with level "06" reached by "LIFT_HIGH"
    And the equipment copy is fed from equipment-management events
    And equipment needs are derived with the policy "on"
    And equipment requirements are "on"
    And a Station "pick-01" is registered with capabilities "pick"
    And worker "worker-42" has checked in at Station "pick-01"
    And work planning publishes a WorkReleased event "evt-high" for work unit "wu-high" on path "pick-zone-a" with the "pick" object {"sku":"SKU-1","quantity":2,"unit":"EACH","site_id":"WH1","from_bin":"WH1-STOR-AMB-A07-03-06-B"}

  @bdd
  Scenario: The derived need is the very string the producer publishes
    Then the "PICK" Task for order "wu-high" requires capabilities "pick,access:LIFT_HIGH"
    When equipment-management publishes that worker "worker-42" signed on to unit "RT-01" at Station "pick-01" as session "sess-1" with capabilities "access:LIFT_HIGH,equip:reach-truck,hu:pallet"
    And Station "pick-01" calls claimNext for task type "PICK"
    Then the response status is 200
    And a "TaskClaimed" domain event is recorded

  @bdd
  Scenario: A sign-on without that class does not satisfy it
    When equipment-management publishes that worker "worker-42" signed on to unit "PT-01" at Station "pick-01" as session "sess-1" with capabilities "access:STEP,equip:pallet-jack,hu:pallet"
    And Station "pick-01" calls claimNext for task type "PICK"
    Then the response status is 409
    And the response is a Problem Details document of type "equipment-required"
    And the problem detail names "access:LIFT_HIGH"
