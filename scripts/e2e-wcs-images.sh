#!/usr/bin/env bash
# Builds the four RELEASED WCS images the WCS e2e (cmd/execution/e2e_wcs_*_integration_test.go) runs against,
# each from its pinned release commit (never `develop`, never a GHCR pull: GHCR is amd64-only). The same four
# shas are in .github/workflows/ci.yml `integration`; raise a pin in both places together.
#
# usage: scripts/e2e-wcs-images.sh [dir holding the sibling clones, default ~/warehouse-systems]
# then:  eval "$(scripts/e2e-wcs-images.sh --env [dir])"; go test -tags=integration ./cmd/execution -run WCS -race -count=1 -timeout 25m
set -euo pipefail
env_only=0
if [ "${1:-}" = "--env" ]; then env_only=1; shift; fi
root="${1:-$HOME/warehouse-systems}"
build() { # repo sha image
	git -C "$root/$1" cat-file -e "$2^{commit}" 2>/dev/null || git -C "$root/$1" fetch -q origin --tags
	git -C "$root/$1" archive "$2" | docker build -q -t "$3" - >&2
}
if [ "$env_only" = 0 ]; then
	build material-flow-control bc26b63e2d74ebb22162eb0f452b881006cfb316 material-flow-control:e2e # v0.1.1
	build asrs-control 1ed1375a06cd447574b613795d129ca7fa826c87 asrs-control:e2e                   # v0.1.2
	build amr-fleet-control c9a54ba4a7a01191d960ca02ee5fa21246e4ab14 amr-fleet-control:e2e         # v0.1.1
	build equipment-emulator b58201e14342c99f5033327214ea317eb2a17962 equipment-emulator:e2e       # v0.1.0
fi
mapdir="$(mktemp -d)"
git -C "$root/amr-fleet-control" show c9a54ba4a7a01191d960ca02ee5fa21246e4ab14:config/map.example.yaml >"$mapdir/map.yaml"
echo "export MATERIAL_FLOW_CONTROL_IMAGE=material-flow-control:e2e ASRS_CONTROL_IMAGE=asrs-control:e2e AMR_FLEET_CONTROL_IMAGE=amr-fleet-control:e2e EQUIPMENT_EMULATOR_IMAGE=equipment-emulator:e2e AMR_FLEET_CONTROL_MAP=$mapdir/map.yaml"
