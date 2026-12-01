The supply-chain contracts and detection settings as they were before contract v2 (commit 9219fbf):
`contracts/` (v1 manifests), `detection.yaml` (the workspace's dataset-specific overlay) and
`config.yaml` (the v1 package defaults). Kept only as input to the converter test
(tests/test_convert_contracts_v2.py), which proves tools/convert_contracts_v2.py reproduces
tests/fixtures/contracts/ byte for byte.
