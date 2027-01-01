# The acceptance test environment

The acceptance cases run against their own test multica cluster, deployed from
`testinfra/test-multica/`. It is a test-environment component, not part of
`deploy/`: `deploy/` stays the product's manifests, while this component is one
complete, isolated, resettable multica deployment (server, persistence and
frontend entry) plus the wiring and self-check entries that point the instance
under test at it.

| Entry | Purpose |
|---|---|
| `deploy.sh` | deploy the test cluster; waits for the rollout and prints the version and digest it ran |
| `reset.sh` | stop the instance under test, wipe runtime/task rows, rebuild the test objects, bind the test agent's model source |
| `recycle.sh` | delete the test namespace |
| `wire.sh` | point the instance under test at the test server and start it |
| `publish-cli.sh` | serve the tested `multica` binary and the `omp` Agent CLI from a read-only in-cluster HTTP source and publish both CLI release lines for the catalog source at the test access point |
| `bind-agent.sh` | bind the test agent to the runtime the instance registers |
| `pin-node.sh` | write the job policy's node selector so the test agent's Jobs land on one node |

See [`testinfra/test-multica/README.md`](../testinfra/test-multica/README.md)
for the addresses, the version anchor and the environment gate. The server
follows upstream's `latest` tag and the round records the digest it actually
ran; `latest` alone is not evidence of which build ran.

## Serving fixture (SCN-7)

[`docs/serving-fixture.md`](serving-fixture.md) provides the single-node k3d
cluster, the dedicated `rsbxd` socket, the tree witness and the read-only
observation helper the serving checklist needs. It is the environment side of
`SCN-7`; the required observations and pass conditions stay in the design's
[serving acceptance page](https://gitea.tsic.top/tsic/foreman-design/src/commit/ffd31f2178b7526806d18554b626a4634e812a48/docs/usage/qa-serving-fixture.md).

Take the fixture, the test environment and the deployment manifests from the
tested tag or build commit. The design's links point at `main`; look up the
tested version before following the steps.
