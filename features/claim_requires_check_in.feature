# Derived from docs/docs/adr/0071-work-is-claimed-only-at-a-checked-in-station.md
# and apis/openapi.yaml claimNext (POST /stations/{stationId}/task-claims):
# with CLAIM_REQUIRES_CHECKIN on (the production default) a station nobody is
# checked in at is refused with 409 station-not-checked-in before the pool is
# read; with it switched off an empty station claims exactly as before. The
# scenario world wires the claim use cases with the rule off, so features about
# other rules need no check-in step; the scenarios here switch it explicitly.
Feature: Work is claimed only at a checked-in station
  A Station pulls work for the person checked in at it. With the check-in rule
  on, an empty Station gets no Task: the work stays in the pool and nothing is
  published until somebody checks in.

  Background:
    Given a running Fulfillment Execution service
    And a Station "pick-01" is registered with capabilities "pick"
    And a "PICK" Task for order "order-1" with a CPT 30 minutes from now requiring capabilities "pick"

  @bdd
  Scenario: With the rule on, a station nobody is checked in at cannot claim
    Given claims require a checked-in station
    When Station "pick-01" calls claimNext for task type "PICK"
    Then the response status is 409
    And the response is a Problem Details document of type "station-not-checked-in"
    And no "TaskClaimed" domain event is recorded
    And the queue depth for "PICK" is 1

  @bdd
  Scenario: With the rule on, a checked-in station claims
    Given claims require a checked-in station
    And worker "worker-42" has checked in at Station "pick-01"
    When Station "pick-01" calls claimNext for task type "PICK"
    Then the response status is 200
    And the claimed Task is the one for order "order-1"
    And the claimed Task is leased to Station "pick-01"
    And a "TaskClaimed" domain event is recorded

  @bdd
  Scenario: With the rule on, a station that checked out cannot claim
    Given claims require a checked-in station
    And worker "worker-42" has checked in at Station "pick-01"
    And Station "pick-01" checks out
    When Station "pick-01" calls claimNext for task type "PICK"
    Then the response status is 409
    And the response is a Problem Details document of type "station-not-checked-in"
    And the queue depth for "PICK" is 1

  @bdd
  Scenario: With the rule switched off, a station nobody is checked in at still claims
    Given claims do not require a checked-in station
    When Station "pick-01" calls claimNext for task type "PICK"
    Then the response status is 200
    And the claimed Task is the one for order "order-1"
    And a "TaskClaimed" domain event is recorded

  @bdd
  Scenario: With the rule on, a station nobody is checked in at cannot form a pick walk
    Given pick batching is on
    And claims require a checked-in station
    When a POST is sent to "/stations/pick-01/work-batches" without a body
    Then the response status is 409
    And the response is a Problem Details document of type "station-not-checked-in"
    And no "TaskClaimed" domain event is recorded
    And the queue depth for "PICK" is 1
