# Derived from docs/docs/adr/0072-tasks-need-equipment-derived-at-creation-matched-at-claim.md
# (decisions 3, 4 and 5) and docs/docs/adr/0073-facility-layout-facts-are-copied-locally-to-derive-equipment-needs.md:
# a task released with its locations gets the equipment it needs stamped ONCE, at creation, from the local
# copy of facility-layout's facts. EQUIPMENT_REQUIREMENTS decides what happens: off changes nothing, shadow
# only counts what on would stamp, on stamps it so GET /tasks and the claim see it. WorkReleased facts
# arrive through the Kafka consumer's message handler, as in the other consumer features. The scenario
# world wires the policy off, so no other feature needs a step from here.
Feature: A task's equipment needs are derived once, when it is created
  Work released for a high rack or a pallet slot needs more than a walking picker. The task gets the
  equipment it needs from the aisle's access profile and the slot's handling unit the moment it is
  created; a profile declared later does not change a task that already exists.

  Background:
    Given a running Fulfillment Execution service
    And facility-layout has declared aisle "WH1-STOR-AMB-A07" with level "06" reached by "LIFT_HIGH"
    And facility-layout has declared that slot "WH1-STOR-AMB-A07-03-06-B" takes "PALLET"

  @bdd
  Scenario: With the policy on, a replenishment from a high pallet slot is stamped with what it needs
    Given equipment needs are derived with the policy "on"
    When work planning has released a REPLENISH request "req-1" of 12 units of SKU "SKU-1" from bin "WH1-STOR-AMB-A07-03-06-B" to bin "WH1-STOR-AMB-A07-03-01-A" with priority "NORMAL" as work unit "wu-rep-1"
    Then the "REPLENISH" Task for order "wu-rep-1" requires capabilities "replenish,access:LIFT_HIGH,hu:pallet"

  @bdd
  Scenario: With the policy on, a pick on a floor level is not stamped and a pick on a high level takes access only
    Given equipment needs are derived with the policy "on"
    When work planning publishes a WorkReleased event "evt-low" for work unit "wu-low" on path "pick-zone-a" with the "pick" object {"sku":"SKU-1","quantity":2,"unit":"EACH","site_id":"WH1","from_bin":"WH1-STOR-AMB-A07-03-01-A"}
    And work planning publishes a WorkReleased event "evt-high" for work unit "wu-high" on path "pick-zone-a" with the "pick" object {"sku":"SKU-1","quantity":2,"unit":"EACH","site_id":"WH1","from_bin":"WH1-STOR-AMB-A07-03-06-B"}
    Then the "PICK" Task for order "wu-low" requires capabilities "pick"
    And the "PICK" Task for order "wu-high" requires capabilities "pick,access:LIFT_HIGH"

  @bdd
  Scenario: A relocation off a high pallet slot and a case break at a high bin are stamped
    Given equipment needs are derived with the policy "on"
    When work planning has released a RELOCATE move "Relocate" of SKU "SKU-1" in plan "plan-7" step 1 as work unit "wu-reloc" from bin "WH1-STOR-AMB-A07-03-06-B" to bin "WH1-STOR-AMB-A07-03-01-A"
    And work planning publishes a WorkReleased event "evt-brk" for work unit "wu-brk" on path "break-zone-a" with the "case_break" object {"lpn":"LPN-1","sku":"SKU-1","loose_bin":"WH1-STOR-AMB-A07-03-06-B","pick_task_id":"pick-1"}
    Then the "RELOCATE" Task for order "wu-reloc" requires capabilities "relocate,access:LIFT_HIGH,hu:pallet"
    And the "BREAK_CASE" Task for order "wu-brk" requires capabilities "break,access:LIFT_HIGH"

  @bdd
  Scenario: With the policy off nothing is derived and no copy is read
    Given equipment needs are derived with the policy "off"
    When work planning has released a REPLENISH request "req-1" of 12 units of SKU "SKU-1" from bin "WH1-STOR-AMB-A07-03-06-B" to bin "WH1-STOR-AMB-A07-03-01-A" with priority "NORMAL" as work unit "wu-rep-1"
    Then the "REPLENISH" Task for order "wu-rep-1" requires capabilities "replenish"
    And the layout copy was read 0 times

  @bdd
  Scenario: With the policy shadow the task is created as before and what on would stamp is counted
    Given equipment needs are derived with the policy "shadow"
    When work planning has released a REPLENISH request "req-1" of 12 units of SKU "SKU-1" from bin "WH1-STOR-AMB-A07-03-06-B" to bin "WH1-STOR-AMB-A07-03-01-A" with priority "NORMAL" as work unit "wu-rep-1"
    Then the "REPLENISH" Task for order "wu-rep-1" requires capabilities "replenish"
    And the derivation counted the need "access:LIFT_HIGH" for "REPLENISH"
    And the derivation counted the need "hu:pallet" for "REPLENISH"

  @bdd
  Scenario: A site outside the allow-list is not derived
    Given equipment needs are derived with the policy "on" for sites "WH2"
    When work planning has released a REPLENISH request "req-1" of 12 units of SKU "SKU-1" from bin "WH1-STOR-AMB-A07-03-06-B" to bin "WH1-STOR-AMB-A07-03-01-A" with priority "NORMAL" as work unit "wu-rep-1"
    Then the "REPLENISH" Task for order "wu-rep-1" requires capabilities "replenish"
    And the layout copy was read 0 times

  @bdd
  Scenario: A task made through POST /tasks has no locations and stays as it is
    Given equipment needs are derived with the policy "on"
    When a POST is sent to "/tasks" with the JSON body {"type":"PICK","cpt":"2026-01-01T13:00:00Z","orderRef":"order-1","requiredCapabilities":["pick"]}
    Then the response status is 201
    And the "PICK" Task for order "order-1" requires capabilities "pick"
    And the layout copy was read 0 times

  @bdd
  Scenario: A missing profile and a missing slot row mean no requirement
    Given equipment needs are derived with the policy "on"
    When work planning has released a REPLENISH request "req-1" of 12 units of SKU "SKU-1" from bin "WH1-STOR-AMB-A08-01-06-A" to bin "WH1-STOR-AMB-A08-01-01-A" with priority "NORMAL" as work unit "wu-rep-2"
    Then the "REPLENISH" Task for order "wu-rep-2" requires capabilities "replenish"

  @bdd
  Scenario: A profile declared after the task exists does not change it
    Given equipment needs are derived with the policy "on"
    When work planning has released a REPLENISH request "req-2" of 12 units of SKU "SKU-1" from bin "WH1-STOR-AMB-A09-01-06-A" to bin "WH1-STOR-AMB-A09-01-01-A" with priority "NORMAL" as work unit "wu-before"
    And facility-layout has declared aisle "WH1-STOR-AMB-A09" with level "06" reached by "VNA"
    And work planning has released a REPLENISH request "req-3" of 12 units of SKU "SKU-1" from bin "WH1-STOR-AMB-A09-01-06-A" to bin "WH1-STOR-AMB-A09-01-01-A" with priority "NORMAL" as work unit "wu-after"
    Then the "REPLENISH" Task for order "wu-before" requires capabilities "replenish"
    And the "REPLENISH" Task for order "wu-after" requires capabilities "replenish,access:VNA"

  @bdd
  Scenario: A layout copy that cannot be read fails the creation, and the release succeeds when it is readable again
    Given equipment needs are derived with the policy "on"
    And the layout copy cannot be read
    When work planning publishes a WorkReleased event "evt-wu-rep-1" for work unit "wu-rep-1" on path "replenish-pickface" with the "replenishment" object {"request_id":"req-1","sku":"SKU-1","from_bin":"WH1-STOR-AMB-A07-03-06-B","to_bin":"WH1-STOR-AMB-A07-03-01-A","quantity":12,"priority":"NORMAL"}
    Then the consumer rejects the message
    And the order "wu-rep-1" has 0 "REPLENISH" Tasks
    And no "TaskCreated" domain event is recorded
    When the layout copy can be read again
    And work planning publishes the WorkReleased event "evt-wu-rep-1" again
    Then the consumer accepts the message
    And the "REPLENISH" Task for order "wu-rep-1" requires capabilities "replenish,access:LIFT_HIGH,hu:pallet"

  @bdd
  Scenario: A task that needs equipment is refused to a station that holds none, and claimed once the occupant signs on
    Given equipment needs are derived with the policy "on"
    And equipment requirements are "on"
    And a Station "pick-01" is registered with capabilities "replenish"
    And worker "worker-42" has checked in at Station "pick-01"
    When work planning has released a REPLENISH request "req-1" of 12 units of SKU "SKU-1" from bin "WH1-STOR-AMB-A07-03-06-B" to bin "WH1-STOR-AMB-A07-03-01-A" with priority "NORMAL" as work unit "wu-rep-1"
    And Station "pick-01" calls claimNext for task type "REPLENISH"
    Then the response status is 409
    And the response is a Problem Details document of type "equipment-required"
    And the problem detail names "hu:pallet"
    When worker "worker-42" signs on to a unit granting "access:LIFT_HIGH,hu:pallet" at Station "pick-01"
    And Station "pick-01" calls claimNext for task type "REPLENISH"
    Then the response status is 200
