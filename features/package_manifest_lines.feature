# package_manifest_lines.feature: ADR 0077, what PackageManifested says the
# package holds (lines) and the own container it ships in.
Feature: PackageManifested carries the package's lines and own container

  Background:
    Given a running Fulfillment Execution service
    And a Station "pack-01" is registered with capabilities "pack"

  @bdd
  Scenario: A carton publishes one line per SKU with the number of scans
    Given a "PACK" Task for order "order-1" with a CPT 60 minutes from now requiring capabilities "pack"
    And Station "pack-01" has claimed the next "PACK" Task
    And Station "pack-01" sealed a Package for the claimed Task with scanned contents "sku-1,sku-1,sku-2"
    When the SLAM weigh-check runs on the Package with an actual weight of 2.00 against an expected weight of 2.00
    And the recorded events are encoded for the integration topic
    Then the "PackageManifested" integration message has "data.lines.0.sku" equal to "sku-1"
    And the "PackageManifested" integration message has "data.lines.0.quantity" equal to "2"
    And the "PackageManifested" integration message has "data.lines.1.sku" equal to "sku-2"
    And the "PackageManifested" integration message has "data.lines.1.quantity" equal to "1"
    And the "PackageManifested" integration message has no "data.lines.2"
    And the "PackageManifested" integration message has no "data.container"

  @bdd
  Scenario: A package shipped in its own case publishes the case's units and dimensions
    Given product-master has declared the CASE GTIN "10012345678902" of SKU "sku-1" with 12 units per pack measuring 400 x 300 x 200 mm and 6500 g
    And a "PACK" Task for order "order-1" with a CPT 60 minutes from now requiring capabilities "pack"
    And Station "pack-01" has claimed the next "PACK" Task
    And Station "pack-01" sealed a Package for the claimed Task in the case of SKU "sku-1" for a line of 12 eaches
    When the SLAM weigh-check runs on the Package with an actual weight of 6.50 against an expected weight of 6.50
    And the recorded events are encoded for the integration topic
    Then the "PackageManifested" integration message has "data.lines.0.sku" equal to "sku-1"
    And the "PackageManifested" integration message has "data.lines.0.quantity" equal to "12"
    And the "PackageManifested" integration message has no "data.lines.1"
    And the "PackageManifested" integration message has "data.container.source" equal to "CASE"
    And the "PackageManifested" integration message has "data.container.gtin" equal to "10012345678902"
    And the "PackageManifested" integration message has "data.container.length_mm" equal to "400"
    And the "PackageManifested" integration message has "data.container.width_mm" equal to "300"
    And the "PackageManifested" integration message has "data.container.height_mm" equal to "200"
    And the "PackageManifested" integration message has "data.container.weight_g" equal to "6500"

  @bdd
  Scenario: A package stored without the data publishes exactly the previous payload
    Given a sealed Package "pkg-old" of order "order-1" is stored with no scan list
    When the SLAM weigh-check runs on the Package with an actual weight of 2.00 against an expected weight of 2.00
    And the recorded events are encoded for the integration topic
    Then the "PackageManifested" integration message data is exactly {"package_id":"pkg-old","order_ref":"order-1","weight_g":2}
