# Derived from docs/docs/adr/0072-tasks-need-equipment-derived-at-creation-matched-at-claim.md
# and apis/openapi.yaml claimNext (POST /stations/{stationId}/task-claims):
# with EQUIPMENT_REQUIREMENTS on, a task whose equipment needs (access:, hu:,
# equip: capabilities) the person at the Station does not hold is refused with
# 409 equipment-required, RETRYABLE; grants belong to the occupant, not the
# station. With the policy off (the default) or shadow, the answer is the
# legacy no-claimable-task. The scenario world wires the policy off, so
# features about other rules need no equipment step.
Feature: Work that needs equipment is claimed only by someone who holds it
  A Station pulls work for the person checked in at it. A Task in a high
  aisle or on a pallet slot also needs what the person's equipment grants;
  the claim refuses that Task instead of leaving the Station with a silent
  empty queue, and nothing is committed by the refusal.

  Background:
    Given a running Fulfillment Execution service
    And a Station "pick-01" is registered with capabilities "pick"
    And worker "worker-42" has checked in at Station "pick-01"
    And a "PICK" Task for order "order-1" at site "WH1" with a CPT 30 minutes from now requiring capabilities "pick,access:LIFT_HIGH"

  @bdd
  Scenario: With the policy on, a station whose occupant holds no grant is refused and told what is missing
    Given equipment requirements are "on"
    When Station "pick-01" calls claimNext for task type "PICK"
    Then the response status is 409
    And the response is a Problem Details document of type "equipment-required"
    And the problem detail names "access:LIFT_HIGH"
    And no "TaskClaimed" domain event is recorded
    And the queue depth for "PICK" is 1

  @bdd
  Scenario: The refusal clears when the sign-on arrives
    Given equipment requirements are "on"
    When Station "pick-01" calls claimNext for task type "PICK"
    Then the response status is 409
    When worker "worker-42" signs on to a unit granting "access:LIFT_HIGH" at Station "pick-01"
    And Station "pick-01" calls claimNext for task type "PICK"
    Then the response status is 200
    And the claimed Task is the one for order "order-1"
    And a "TaskClaimed" domain event is recorded

  @bdd
  Scenario: A session left open by the previous occupant grants nothing to the next one
    Given equipment requirements are "on"
    And worker "worker-42" signs on to a unit granting "access:LIFT_HIGH" at Station "pick-01"
    And Station "pick-01" checks out
    And worker "worker-43" has checked in at Station "pick-01"
    When Station "pick-01" calls claimNext for task type "PICK"
    Then the response status is 409
    And the response is a Problem Details document of type "equipment-required"
    And the queue depth for "PICK" is 1

  @bdd
  Scenario: A task that also lacks a path capability is skipped, never reported as an equipment refusal
    Given equipment requirements are "on"
    And a "PICK" Task for order "order-2" at site "WH1" with a CPT 10 minutes from now requiring capabilities "pick,hazmat,access:LIFT_HIGH"
    And worker "worker-42" signs on to a unit granting "access:LIFT_HIGH" at Station "pick-01"
    When Station "pick-01" calls claimNext for task type "PICK"
    Then the response status is 200
    And the claimed Task is the one for order "order-1"

  @bdd
  Scenario: With the policy off, the answer is the legacy one
    When Station "pick-01" calls claimNext for task type "PICK"
    Then the response status is 409
    And the response is a Problem Details document of type "no-claimable-task"
    And the queue depth for "PICK" is 1

  @bdd
  Scenario: Shadow never refuses and never lets a grant claim work
    Given equipment requirements are "shadow"
    And worker "worker-42" signs on to a unit granting "access:LIFT_HIGH" at Station "pick-01"
    When Station "pick-01" calls claimNext for task type "PICK"
    Then the response status is 409
    And the response is a Problem Details document of type "no-claimable-task"

  @bdd
  Scenario: The work-batch route refuses the same way
    Given pick batching is on
    And equipment requirements are "on"
    When a POST is sent to "/stations/pick-01/work-batches" without a body
    Then the response status is 409
    And the response is a Problem Details document of type "equipment-required"
    And the queue depth for "PICK" is 1
