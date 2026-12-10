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
| `bind-agent.sh` | bind the test agent to the runtime the instance registers |
| `pin-node.sh` | write the job policy's node selector so the test agent's Jobs land on one node |

See [`testinfra/test-multica/README.md`](../testinfra/test-multica/README.md)
for the addresses, the version anchor and the environment gate. The server
follows upstream's `latest` tag and the round records the digest it actually
ran; `latest` alone is not evidence of which build ran.
