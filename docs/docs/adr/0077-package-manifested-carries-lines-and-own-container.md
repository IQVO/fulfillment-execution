---
id: 0077-package-manifested-carries-lines-and-own-container
title: "77. PackageManifested carries the package's lines and own container"
---

# 77. PackageManifested carries the package's lines and own container

## Status

Accepted.

## Context

outbound-shipping must build a despatch advice and, later, a pallet plan from
facts, without calling this service. `PackageManifested` names no SKU, no
quantity and no dimensions.

The package keeps a SKU scan list with no quantity field. A ship-in-own-container
package (ADR 0056) names its one SKU once while holding a whole case, and did not
keep the case's units per pack.

## Decision

`PackageManifested` gains two optional `data` members, omitted when unknown:

- `lines: [{sku, quantity}]`, one entry per SKU in first-scan order. Own
  container: the case's units per pack. Carton: the number of times the scan list
  names the SKU.
- `container: {source, gtin, length_mm, width_mm, height_mm, weight_g}`, own
  container only, as copied at seal time.

The type and `dataschema` stay `v1`: the change is additive. Migration 0033 adds
`packages.container_units_per_pack`. There is no new publish path and no flag.
The analytics stream is unchanged.

## Consequences

- Consumers that pin this service's AsyncAPI need a pin refresh.
- A carton quantity is only as good as the pack station's scan list: a client
  that sends each SKU once regardless of quantity publishes quantity 1.
- A case package sealed before migration 0033 has no units per pack, so it
  publishes `container` but no `lines`. A carton's scan list was already stored,
  so a carton sealed before this change and manifested after it publishes
  `lines`.

## Alternatives rejected

- A new event: a second ordering problem between two facts of one package.
- outbound-shipping reading order-management: it has no lines per package.
