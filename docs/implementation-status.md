# Implementation status against the design

This page records which design points have an implementation symbol and a
named test at a stated commit. It is not a runtime acceptance record.

- **Basis:** `tsic404/foreman@f4bff444868a5491c348d064dd66cab751419adb`, the
  `main` head this page was written against. All paths below are relative to
  the repository root at that commit.
- **Census source:** the design repository's frozen census at
  `tsic/foreman-design@17207609773b7b0ad695c3ac1731d31d4a00f6f6`
  (`docs/design/feature-status.md`), which was based on
  `tsic404/foreman@d442204ea9038170df1d63aba0e832fcd596b6eb`.
- **Re-done scope:** every `file::symbol` below was re-checked at the basis
  commit. The statuses that changed between `d442204` and `f4bff44` were
  re-derived from the current tests: the run-detail projection closed the
  V2-C14 / V2-AC12 implementation gap, and four files carrying design-number
  headers were added (`release_impact_test.go` TC05,
  `overview_run_rows_test.go` TC-UI-01, `sync_directory_retention_test.go`
  TC-SYNC-02, `download_window_test.go` TC12). Every other row carries the
  frozen census's status at `d442204`; behavior changes after that base were
  not re-adjudicated.

The design's M/C/AC text remains authoritative. This page only states where the
implementation and its tests live. Update a row in the same commit as the code
or test change it describes.

## Status vocabulary

| Status | Meaning |
|---|---|
| Implemented | The basis commit has a symbol for the behavior and a named test for it (`file::symbol`). A qualifier names any sub-behavior that is covered only partially. |
| Partial | The existing tests cover only part of the point; what is proven and what is not are stated separately. An unproven part is not inferred to be implemented or missing. |
| Missing by design | The design requires the behavior but the implementation lacks it. The distinction between an implementation gap (no symbol) and a numbering gap (no numbered case) is stated. |
| Out of scope | The point is a non-goal, out of scope or forbidden by the design's scope page; it is not merged in this round. |
| Undetermined | The available evidence cannot decide the point. Missing evidence is not evidence of a defect. |

`Implemented` only means the basis commit has implementation and test
evidence. It does not mean the point passed a real-cluster acceptance. Cluster
scripts (`tests/acceptance/*_cluster.sh`, `uat-*-cluster.sh`) and pre-filled
rendering tests are registered at their actual assertion scope, never as proof
of a complete scenario. Cases for the old Workspace layout or the old template
are narrow regression evidence and do not prove the current fixed-Job path.

A `::Test…` entry with no path continues the file named before it.

## M-1 sources and claims

| Point | Name | Status | Implementation | Test evidence |
|---|---|---|---|---|
| V2-C01 | Readiness check per Issue, without taking a slot | Implemented | `internal/rules/readiness.go::Service.Readiness` | `tests/acceptance/tc01_readiness_test.go::TestReadinessEachOutcome__ComesFromItsConstructedPrecondition`, `::TestReadinessCheck__IsReadOnlyAndDispatchRevalidates`, `::TestReadinessOfflineStaleUnsyncedEvidence__StaysUndetermined` |
| V2-C02 | Runtime switch and claim handover | Implemented | `internal/scheduler/claim_scope.go::ClaimScope`, `internal/catalog/binding.go` | `tests/acceptance/tc02_runtime_handoff_test.go::TestBindingSwitchBeforeClaim__FollowsUpstreamConfirmation`, `::TestLostClaimResponse__StaysPendingReconciliation`, `::TestTerminalOrRevokedUpstream__SettlesInTheOriginalDomain` |
| V2-C15 | Source registration and sync | Implemented | `internal/catalog/service.go::Service.Register`, `internal/catalog/sync.go::Service.Sync`, `::diffTombstones` | `internal/catalog/sync_test.go::TestManualSyncPublishesTheCompleteDirectory`, `::TestFailedSyncKeepsThePreviousGenerationAndSparesOtherSources`, `::TestRevokedCredentialKeepsTheSnapshotAndBlocksUse`, `internal/catalog/binding_test.go::TestBindingOnATombstonedAgentIsClosed`, `tests/acceptance/sync_directory_retention_test.go::TestTruncatedProjectPage__KeepsEveryObjectOfThePreviousGeneration`, `::TestAutoSyncOff__KeepsTheBindingsAndTheManualSync`, `::TestRevokedCredential__ClosesTheSelectorAndTheWriteEntrance`, `::TestConfirmedDeletion__ReadsBackAsATombstone`, `tests/acceptance/tc08_source_isolation_test.go::TestTechMultiWS02SourceIsolation`. The numbered case is present at the basis. The immediate block after revocation is asserted for the selector and the write entrance; it is not asserted separately for every other downstream entry. |
| V2-C16 | Agent runtime editing | Implemented | `internal/catalog/admin.go` (write gate), `internal/catalog/binding.go` | `tests/acceptance/tc_bind_03_binding_test.go::TestBindingWrite__SucceedsOnlyAfterUpstreamReadBack`, `::TestBindingRefusalTimeoutOrCompetingEdit__NeverShowsSuccess`, `::TestUnmanagedBindingSwitch__KeepsUpstreamIDAndCreatesNothing` |

## M-2 dispatch and attempt coordination

| Point | Name | Status | Implementation | Test evidence |
|---|---|---|---|---|
| V2-C03 | Delivery, recovery and credentials of one attempt | Implemented | `internal/state/coord.go::redisStore.pickupDelivery`, `::commitTerminal`, `::commitDecidedReport`, `internal/auth/issuer.go::Issuer.Verify` | `tests/acceptance/tc06_single_dispatch_test.go::TestTechMulti07SingleEnqueueSingleDispatch`, `tc06_pending_queue_test.go::TestForward02TerminalReportSurvivesTheUpstreamOutage`, `tc07_cross_task_test.go::TestTechAuth02CrossTaskAndExpiredTokens`, `tc08_workspace_state_test.go::TestTechWorkspaceState01SeedRefreshAndPresence` |
| V2-C06 | Protocol fidelity, recoverable terminal state and health evidence | Implemented | `internal/proxy/client.go::Client.Passthrough`, `::forwardableHeader`, `internal/proxy/backoff.go::backoff.next`, `internal/observability/health.go::Health.Stopped` | `tests/acceptance/tc10_fidelity_test.go::TestTechForward03DirectAndProxiedAreIndistinguishable`, `tc10_failure_semantics_test.go::TestTechForward08FailureSemantics`, `tc10_header_fidelity_test.go::TestForward04HeaderSetVerbatim`, `tc06_terminal_immutability_test.go::TestMapping01TerminalClassificationIsIrreversible` |
| V2-C19 | Rule preview and dispatch snapshot | Implemented | `internal/rules/resolver.go` (preview and match), `internal/scheduler/config.go` (frozen digest) | `tests/acceptance/tc_rule_05_rules_test.go::TestRulePreview__IsReadOnlyAndNeverChangesTheRuntime`, `tc01_readiness_test.go::TestReadinessPreviewHit__IsNotReadiness` |
| V2-C18 | Rule publication and environment selection | Implemented | `internal/rules/rules.go::Service.Publish`, `internal/rules/resolver.go::Service.Bind` | `tests/acceptance/tc_rule_05_rules_test.go::TestSameLevelRuleConflict__RefusesPublishWhileTheOldRevisionResolves`, `::TestUnknownProjectContext__BlocksInsteadOfFallingBack`, `::TestAbsentProjectContext__UsesOnlyProjectlessRules`, `::TestRuleEnvironmentSelection__RefusesUnregisteredOrMismatchedEnvironment`, `::TestRuleContinuation__NeverSwitchesEnvironment`, `::TestRuleConcurrentDispatch__NeverExceedsTheHardCap`, `::TestRuleRollback__RevalidatesAndNeverResurrectsRetiredTargets`, `::TestRulePublish__IsAtomicWhenTheStoreRejectsTheCommit` |

## M-3 Job preparation and remote execution

| Point | Name | Status | Implementation | Test evidence |
|---|---|---|---|---|
| V2-C08 | rsbx carrier and frozen inputs | Implemented; the node state-root projection sub-item is missing, see V2-C31 | `internal/attempt/types.go::Binding`, `internal/jobbuilder/fixed.go::Builder.fixedPodSpec`, `::bindingMatchesEntry` | `tests/acceptance/tc_job_09_cli_download_test.go::TestFixedJobBinding__RefusesUnfrozenCarrierAndProxyInputs`, `tc_job_08_fixed_carrier_test.go::TestFixedJobColdStart__PreparesExactlyTwoCLIs`, `internal/attempt/download_test.go::TestBindingValidateRequiresFrozenCarrierInputs`. The fixed render's `home` and `attempt-state` volumes are `emptyDir`; it projects no node state root and sets no cache root. |
| V2-C09 | Dual-CLI selection and distribution | Implemented | `internal/attempt/download.go::ProxyCache.Ensure`, `::writeVerified`, `internal/proxy/clidist.go::CLIDistribution.ServeHTTP`, `::frozenCLIAllowed` | `tests/acceptance/tc_job_10_cli_artifact_test.go::TestProvenance01CLIsAreVerifiedUpstreamArtifacts`, `tc_job_09_cli_download_test.go::TestFixedJobUnauthorizedCLIRequest__RefusedBeforeReady` |
| V2-C10 | Preconditions for preparation and registration | Implemented | `internal/attempt/supervisor.go::Supervisor.Run`, `::verifySession`, `::verifyRegistration` | `tests/acceptance/tc_job_08_fixed_carrier_test.go::TestFixedJobReadyIdentity__MustMatchFrozenFacts`, `::TestFixedJobRegistrationMismatch__ZeroExecution` |
| V2-C11 | Proxy download and preparation failures | Implemented | `internal/attempt/supervisor.go::Supervisor.logPrepareFailure`, `internal/attempt/download.go::DownloadError` | `tests/acceptance/tc_job_09_cli_download_test.go::TestFixedJobDownloadFailure__NamesTheArtifactAndNeverFallsBack`, `tc_job_08_fixed_carrier_test.go::TestFixedJobPrepareFailure__ZeroExecution` |
| V2-C12 | Registration and execution failures | Implemented | `internal/attempt/supervisor.go::Supervisor.recoverPrior` | `tests/acceptance/tc_job_08_fixed_carrier_test.go::TestFixedJobInterruption__NeverReplaysOrSwitchesEndpoint`, `::TestFixedJobReadyUnknown__IsolatesWithoutFallback` |
| V2-C29 | Delivery surface of the Job-side adapters | Implemented | `internal/jobexec/adapters.go::Prepare`, `::Ready`, `::Register`, `::Run`, `::Status`, `::Begin`, `::Bind`, `::MarkStarted`, `internal/jobexec/doc.go` | `tests/acceptance/tc_job_08_fixed_carrier_test.go::TestFixedJobSharedLedger__GatesRebuiltPods`, `::TestFixedJobUnconfirmedClose__StaysIsolatedAcrossRestart` |
| V2-C30 | Session execution posture | Partial | `internal/jobbuilder/fixed.go::Builder.fixedPodSpec` (projects only `/dev/fuse` and the named socket; refuses the container-runtime socket) | `tests/acceptance/tc_job_11_session_plane_test.go::TestTCJob11FixedRenderCarriesTheSessionPlane` (fixed carrier socket/TLS projection and host-namespace rendering), `internal/jobexec/adapters_test.go::TestReadyRefusesAMismatchedIdentity` (adapter refuses a mismatched identity; not a whole-Job zero-delivery proof). Old-template regression, not positive evidence: `tc_job_11_permission_boundary_test.go::TestSecurity01PermissionBoundary`, `tc_job_11_auth_05_cluster.sh`, `tc_job_11_security_01_cluster.sh`. Unproven: a real session on each of the local-socket and authenticated-network endpoint types, its remote execution and return to the original domain; whole-Job zero delivery under a real certificate identity error. |
| V2-C27 | Installation and cutover boundary | Implemented | `internal/migration/service.go::Service.Import`, `::Cutover`, `::Rollback`, `::Resume`, `::Restore`, `internal/migration/types.go::Inventory`, `::Item`, `internal/coordination/leader.go::Leader`, `internal/lifecycle/shutdown.go::DeregisterOnShutdown` | `internal/migration/service_test.go::TestImportDraft__ClassifiesCarrierEnvironmentCLIAndSecret`, `::TestImportDraft__ReportsEveryUnmappedItemExplicitly`, `::TestCutover__PausesDrainsVerifiesAndResumes`, `::TestCutoverDrainTimeout__KeepsDispatchPaused`, `::TestCutoverVerificationFailure__RollsBackAndKeepsDispatchPaused`, `::TestCutover__RefusesMoreThanOneLiveInstance`, `::TestRollback__RestoresPreviousGenerationWithoutReplay`, `::TestRestore__StopsDispatchAndFailsAnInterruptedCutover`, `tests/acceptance/tc06_two_replica_startup_test.go`, `tc10_shutdown_deregistration_test.go` |

## M-4 environment, capacity and reclamation

| Point | Name | Status | Implementation | Test evidence |
|---|---|---|---|---|
| V2-C07 | Shared state and safe reclamation | Partial (the remote in-lock recheck is proven; the fixed-Job node bare-repo sub-item shares the V2-C31 gap) | `internal/remotemaint/service.go::Service.reclaimOne`, `::recheck`, `internal/remotemaint/lock.go::KeyedLocker` | `tests/acceptance/tc11_remote_maintenance_test.go::TestRemoteMaintenance__RechecksBeforeDelete`. Node bare-repo sub-item: the fixed Job projects no node state root (see V2-C31); same-domain mutual-exclusion writes and an independent work tree are unproven for the current fixed path. `internal/gc/gc.go::Collector.RunOnce` and `tests/acceptance/tc11_concurrent_checkout_test.go::TestCache02ConcurrentCheckoutLeavesCacheIntact` judge the old Workspace layout only (narrow regression evidence). |
| V2-C17 | Environment registration and retirement | Implemented | `internal/environment/service.go::Service.Register`, `internal/environment/admin.go::AdminHandler` (verify/drain/retire) | `tests/acceptance/tc_env_04_environment_test.go::TestUnverifiedEnvironmentTargets__NeverEnterThePool`, `::TestEnvironmentDrain__RefusesNewSlotsWithoutEvictingInFlight`, `::TestEnvironmentRetirement__WaitsForSlotsCleanupsAndRuleReferences`, `::TestEnvironmentRetirement__LeavesATombstoneAndSparesTheHostTree` |
| V2-C26 | Remote maintenance and trust domains | Partial | `internal/scheduler/environment.go::Scheduler.isolateEnvironment`, `::releaseEnvironmentAfterPodClose` | `tests/acceptance/tc_job_08_fixed_carrier_test.go::TestFixedJobUnconfirmedClose__StaysIsolatedAcrossRestart`, `tc11_remote_maintenance_test.go::TestRemoteMaintenance__ConfirmsIsolatedSlotOnlyAfterClose`, `::TestRemoteMaintenance__RechecksBeforeDelete`, `internal/rules/rules_test.go::TestContinuationWaitsForItsOriginalEnvironment`. The old chat-session node-affinity/index learning cases are node-side narrow evidence only. Unproven: distinguishing a Docker/Nix partial failure without blocking tasks that do not need it, switching only after a Nix generation is ready, and audit of manual un-isolation. |
| V2-C31 | Task repository objects belong to the node state root | Missing by design (implementation gap; old-layout cases are narrow evidence) | Gap: `internal/jobbuilder/builder.go::Builder.Build` goes through `renderFixed`, and `internal/jobbuilder/fixed.go::Builder.fixedPodSpec` gives `home`/`attempt-state` as `emptyDir`, with no node-repo root volume and no cache-root setting. Old Workspace layout: `internal/gc/gc.go::Collector.expireRepos`, `tests/acceptance/tc08_node_state_test.go::TestTechMultiWS04NodeStatePartitioned`, `::TestTechMultiWS04SymlinkDoesNotCrossWorkspaces`, `tc11_concurrent_checkout_test.go::TestCache02ConcurrentCheckoutLeavesCacheIntact` | `tc09_cache_01_cluster.sh` (old mark/timestamp comparison) and `tc11_cache_02_cluster.sh` (concurrent `fsck`) use old paths and do not prove partition, actual checkout or object continuity for a fixed attempt. |

## M-5 CLI, configuration and discovery

| Point | Name | Status | Implementation | Test evidence |
|---|---|---|---|---|
| V2-C04 | Cold start without a business Job | Partial (the current control-plane discovery path has evidence; old probe-Job cases do not prove it) | Entry `cmd/foreman/main.go` (`newControlPlaneDiscovery`/`resolveStartupDeclarations`), `internal/discovery/service.go::Service.Submit`, `::VerifyAdapter`, `::Models` | `cmd/foreman/startup_discovery_test.go::TestControlPlaneDiscoveryRegistersVerifiedRuntime`, `::TestProductionStartupResolvesThroughTheControlPlaneSeam`, `internal/discovery/discovery_test.go::TestFourResultClassesStayDistinct`, `::TestOldGenerationDoesNotOverwriteNew`, `::TestUnsupportedIsNotAnEmptySuccess`. Old-path narrow regression: `tests/acceptance/tc03_discovery_test.go::TestTechMultiWS09NoManifestDiscovery` and peers simulate registration from a created probe Job. Unproven: end-to-end "no separate probe Pod, no business slot" for the current path. |
| V2-C05 | Pre-publication impact preview | Implemented | `internal/release/service.go::Service.Impact`, `::impactFor` | `internal/release/release_test.go::TestImpactNamesNextStartAgentsAndUnknownScope`, `::TestMulticaCLIImpactCoversEveryManagedBackend`, `::TestImpactUsesFrozenRunFactsNotHistory`, `::TestImpactKeepsUnknownRunFactsVisible`, `::TestImpactRefusesAMovedCandidateSet`, `internal/console/test/console.test.mjs` (`V2-C05 never renders an unknown impact as zero`), `tests/acceptance/release_impact_test.go::TestImpactAfterTheGenerationMoves__RefusesTheStalePreviewAndRecomputes`, `::TestPublishWithAStaleCandidateSet__ConflictsAndKeepsThePointer`, `::TestPublishRecomputesTheImpactSummary__FromTheDirectoryAtSubmit`, `::TestAutoReleaseAndManualPublish__RecordTheSameImpactSummary`. The numbered case is present at the basis. |
| V2-C20 | CLI definition and publication verification | Implemented | `internal/release/verify.go::Verifier`, `::executableMachine`, `internal/release/service.go::Service.Publish`, `::RegisterDefinition` | `tests/acceptance/tc_cli_06_release_test.go::TestCLIRelease__PublishesOnlyACompletelyVerifiedSet`, `::TestUnknownCLIAdapter__IsNeverTrusted`, `::TestUntrustedCLISource__IsRefused` |
| V2-C21 | Update request, rollback and retention | Implemented | `internal/release/service.go::Service.Check`, `::Run`, `::checkDue` | `tests/acceptance/tc_cli_06_release_test.go::TestCLIFailedPublish__KeepsPointerAndRepeatsConverge`, `::TestCLIRollback__IsVerifiedExactAndProtectsFrozenDigests` |
| V2-C22 | Agent configuration and Secrets | Implemented | `internal/agentconfig/service.go::Service.Write`, `::Project`, `::Bind` | `tests/acceptance/tc_cfg_07_config_secret_test.go::TestValidatedConfigContent__IsNeverStoredOrEchoed`, `::TestConfigProjection__CarriesOnlyTheSelectedBackend`, `::TestConfigRotation__FreezesInFlightAttempt`, `::TestConfigRevocation__IsNotDelayedByAFrozenSnapshot` |
| V2-C25 | Model discovery request and recovery | Partial | `internal/discovery/service.go::Service.findUpstreamLocked`, `::authorizedReplay`, `internal/proxy/reporter.go::ModelCatalogReporter.Submit`, `::OnAck` | `internal/discovery/discovery_test.go::TestDuplicateUpstreamRequestExecutesOnce`, `::TestConcurrentDuplicateWaitsForTheOneExecution`, `::TestSameFingerprintRefreshKeepsGenerationOrdering`, `internal/discovery/rework_test.go::TestSubmitAfterTrustRevocationDoesNotReplayTheCache`, `::TestReplayOfTheSameUpstreamRequestAfterRevocationIsUnsupported`, `::TestBoundExecutionUsesVerifiedCLIAndConfig`, `::TestModelCatalogInvalidatesOnEveryGenerationComponent`. `Service.recover` records leftover queued/running requests as failed at startup; that is an implementation, not a restart-report test. Old-path narrow regression: `tests/acceptance/tc04_idempotence_test.go::TestCatalog03DuplicateForwardIsIdempotent`, `tc_model_09_probe_isolation_test.go::TestCatalog05ProbeCredentialAndIsolationFaces`, `tc_model_09_attribution_test.go::TestStartup03DirectoryAttributionFollowsTheServedRuntime` (probe-Job forwarding). Unproven: associating and reporting the original upstream request after discovery service restart; discovery execution gaining no admin token or business credential. |
| V2-C28 | Download throttling isolated from heartbeat and result reporting | Partial | `internal/proxy/clidist.go::DownloadLimiter` (separate from the control-plane budget), `internal/attempt/types.go` (per-attempt download budget) | `tests/acceptance/tc12_download_isolation_test.go::TestSaturatedCLIDownload__LeavesControlPlaneUntouched`, `tests/acceptance/download_window_test.go::TestControlRequestsAcrossTheDownloadWindow__KeepTheirOwnBudget` (25 heartbeats each answer 200 inside their own 250ms client deadline while one download is held; the artifact source is read once; a second download gets 429). Unproven: upstream confirmation of the result inside the configured request timeout. |

## M-6 console and audit

| Point | Name | Status | Implementation | Test evidence |
|---|---|---|---|---|
| V2-C13 | Overview resource counts | Implemented | `internal/catalog/overview.go::Service.Overview` | `internal/catalog/overview_test.go::TestOverviewCountsDistinctObjectsAcrossSources`, `::TestOverviewCountsOnlyValidConnections`, `::TestOverviewWithoutRunFactsIsUnavailable`, `internal/console/test/console.test.mjs` (`UI-01 counts in-flight agents by identity and rows by attempt`, `UI-01 does not turn unavailable run facts into zero`), `tests/acceptance/overview_run_rows_test.go::TestOverviewWithoutRunFacts__ReadsAsUnavailable` |
| V2-C14 | Overview runs and interaction | Implemented (read model and detail facts); the console's real pointer/keyboard/tap interaction has no implementation test | `internal/catalog/overview.go::Service.Overview`, `::attemptView`, `cmd/foreman/catalog.go` (`RunningAttempts` fills the frozen issue title, environment and remote identity), `internal/console/console.go::Handler` | `internal/catalog/overview_test.go::TestOverviewInProgressDedupesAgentsNotAttempts`, `internal/console/console_test.go::TestConsoleServesTheShellAndItsModules`, `internal/console/test/console.test.mjs` (`UI-01 exposes Server, Workspace, Issue and environment on hover, focus and click`, `UI-01 removes finished runs from the home page`, `UI-01 does not turn unavailable run facts into zero`), `tests/acceptance/overview_run_rows_test.go::TestOverviewRunRows__CarryTheDetailFactsTheConsoleRenders`, `::TestOverviewRunRows__CropToTheGrant`. The basis commit closed the former gap where production rows carried no issue title or remote node. Browser interaction remains acceptance evidence, not a code gap. |
| V2-C23 | Run logs and audit | Implemented | `internal/observability/logging.go::redactHandler`, `::redactAttr`, `internal/observability/endpoints.go::OpsHandler`, `NewOpsHandler`, `internal/observability/metrics.go` | `tests/acceptance/tc_ops_10_metrics_test.go::TestTechObservability01UsageLabelSpaceBounded`, `tc_ops_10_config_error_liveness_test.go::TestTechOps01OpsCredentialGate`, `tc_ops_10_liveness_surface_test.go::TestTechOps02HealthEndpointStaysAvailableWhileServing` |
| V2-C24 | Management and development permissions | Partial (K8s RBAC, Job token and cross-Workspace protection have evidence; the Multica governance surface is undetermined) | `internal/auth/issuer.go::Issuer.Verify`, `::revocationVerdict`, `internal/catalog/service.go::Service.GrantForScopes`, `internal/observability/endpoints.go::OpsHandler.visibleScopes`, `::cropToGrant` | `tests/acceptance/tc_auth_11_cluster_scope_test.go::TestForbidden08ClusterObjectScope`, `tc_auth_11_token_lifecycle_test.go`, `tc_rule_05_rules_test.go::TestWorkspaceScopedCredential__CannotMutateRules`, `tc_bind_03_binding_test.go::TestCrossWorkspaceBinding__CannotBeSmuggled`. Undetermined: a development run delivering results without changing Multica governance (prompts/skills/permissions/copying Agents/high-privilege delegation), the approved governor's scope, and equal judgement across the CLI/SDK/direct HTTP/automatic-wakeup entries. |

## Acceptance criteria (V2-AC01…V2-AC25)

A criterion's status here is the implementation repository's test evidence; it
does not replace a real-cluster acceptance verdict.

| Criterion | Name | Contracts | Status | Test evidence |
|---|---|---|---|---|
| V2-AC01 | Read-only readiness check | V2-C01 | Implemented | `tests/acceptance/tc01_readiness_test.go::TestReadinessEachOutcome__ComesFromItsConstructedPrecondition` and 3 more cases |
| V2-AC02 | Runtime handover follows the confirmation chain | V2-C02 | Implemented | `tests/acceptance/tc02_runtime_handoff_test.go::TestConfirmedClaim__KeepsOriginalOwnerAfterUiShowsUnmanaged` and 5 more cases |
| V2-AC03 | First task from a cold start | V2-C04, C08–C12 | Partial | Current control-plane discovery: `cmd/foreman/startup_discovery_test.go::TestControlPlaneDiscoveryRegistersVerifiedRuntime`, `::TestProductionStartupResolvesThroughTheControlPlaneSeam`. Fixed Job preparation and registration: `tests/acceptance/tc_job_08_fixed_carrier_test.go::TestFixedJobColdStart__PreparesExactlyTwoCLIs`, `::TestFixedJobReadyIdentity__MustMatchFrozenFacts`, `::TestFixedJobRegistrationMismatch__ZeroExecution`. Simulation/old-path regression (not fixed-Job evidence): `tc03_end_to_end_test.go::TestLifecycle01EndToEndClosedLoop`, `tc03_registration_heartbeat_test.go::TestProtocol01RegistrationAndHeartbeatStreams`, `tc03_start_conflict_test.go::TestLifecycle01StartConflictRunningAdopts`. Unproven: production cold-start-to-first-task end to end (real proxy downloads, version/digest, remote execution evidence chain). |
| V2-AC04 | A model failure is not an empty success | V2-C04, C25 | Partial | Current path: `internal/discovery/discovery_test.go::TestFourResultClassesStayDistinct`, `::TestOldGenerationDoesNotOverwriteNew`, `::TestUnsupportedIsNotAnEmptySuccess`, `::TestOMPModelListRejectsMalformedShapes`, `internal/discovery/rework_test.go::TestModelCatalogInvalidatesOnEveryGenerationComponent`, `::TestSubmitAfterTrustRevocationDoesNotReplayTheCache`. Old/other-path regression: `tc03_discovery_failure_test.go::TestTechMultiWS11DiscoveryFailure`, `tc04_budget_expiry_test.go` (old probe-Job path), `tc_model_09_fail_test.go::TestStartup03FailRegisterRefusedOnProviderMiss` (business-Job registration refusal, not current independent discovery). Unproven: end-to-end configuration rotation on the current path. |
| V2-AC05 | An update impact contains only future resolvers | V2-C05 | Implemented | `internal/release/release_test.go::TestImpactNamesNextStartAgentsAndUnknownScope`, `::TestMulticaCLIImpactCoversEveryManagedBackend`, `::TestImpactUsesFrozenRunFactsNotHistory`, `::TestImpactKeepsUnknownRunFactsVisible`, `::TestImpactRefusesAMovedCandidateSet`, `internal/console/test/console.test.mjs` (`V2-C05 never renders an unknown impact as zero`), `tests/acceptance/release_impact_test.go::TestImpactAfterTheGenerationMoves__RefusesTheStalePreviewAndRecomputes`, `::TestPublishWithAStaleCandidateSet__ConflictsAndKeepsThePointer`, `::TestPublishRecomputesTheImpactSummary__FromTheDirectoryAtSubmit`, `::TestAutoReleaseAndManualPublish__RecordTheSameImpactSummary` |
| V2-AC06 | Delivery and rebuild do not open another business attempt | V2-C03 | Implemented | `tests/acceptance/tc06_cross_instance_delivery_test.go::TestTechMulti02CrossInstanceDeliveryAndTerminalSingleWrite`, `tc06_restart_01_projection_test.go::TestRestart01AbsentStartFactsProjectEmptyThenAdopt`, `tc06_permanent_rejection_test.go::TestForward06PermanentRejectionExitsTheQueue` and peers |
| V2-AC07 | Proxy behavior and credential scope are preserved | V2-C03 | Implemented | `tests/acceptance/tc07_credential_isolation_test.go::TestAuth03JobFaceCarriesNoServerCredential`, `tc07_credential_routing_test.go::TestAuth01CredentialRouting`, `tc07_session_invalidation_test.go::TestCatalog11ProbeTokenDiesWithItsSession` |
| V2-AC08 | Source state and cache stay in their domain | V2-C03 | Implemented | `tests/acceptance/tc08_workspace_state_test.go::TestTechWorkspaceState01SeedRefreshAndPresence`, `tc08_hit_test.go::TestSkillCache01FreshHitAnswersWithoutUpstream`, `tc08_degradation_test.go::TestSkillCache05MissingDamagedAndRestartDegradeToMiss`, `tc08_refresh_test.go::TestSkillCache03MissForwardsAndRefreshReplaces` |
| V2-AC09 | An unknown remote state is not released early | V2-C01, C03, C26 | Partial | Proven: `tests/acceptance/tc_job_08_fixed_carrier_test.go::TestFixedJobUnconfirmedClose__StaysIsolatedAcrossRestart`, `tc11_remote_maintenance_test.go::TestRemoteMaintenance__ConfirmsIsolatedSlotOnlyAfterClose`, `internal/rules/rules_test.go::TestContinuationWaitsForItsOriginalEnvironment`. The old chat-session node-affinity/index cases are node-side narrow evidence only. Unproven: the remote work tree's ownership after the Pod moves hosts, and client cleanup not touching the remote tree, end to end. |
| V2-AC10 | Protocol fidelity and failure attribution | V2-C06 | Implemented | `tests/acceptance/tc10_fidelity_test.go::TestTechForward03DirectAndProxiedAreIndistinguishable`, `tc10_terminal_body_test.go::TestLifecycle02TerminalReportBodyArrivesFieldForField`, `tc10_control_channel_test.go::TestWS01SubscriptionAndPushDrivenClaim`, `tc10_shared_state_outage_test.go::TestTechMulti05SharedStateOutage` |
| V2-AC11 | Reclamation recheck avoids racing deletions | V2-C07, C31 | Partial (the node bare-repo sub-item is affected by the V2-C31 implementation gap) | Proven: `tests/acceptance/tc11_remote_maintenance_test.go::TestRemoteMaintenance__RechecksBeforeDelete`, `tc11_sweep_test.go::TestCatalog08StaleProbeSweepCoversBothFaces`, `tc11_isolated_test.go::TestCache03IsolatedShapeKeepsForemanClosedLoop`. Node bare-repo sub-item: `tc11_concurrent_checkout_test.go::TestCache02ConcurrentCheckoutLeavesCacheIntact` and `tc11_cache_02_cluster.sh` use the old Workspace layout (narrow evidence); the fixed Job projects no node root (see V2-C31), so "the node collector deletes only inside the approved node root" is unproven for the current path. |
| V2-AC12 | Home counts and the in-progress list are recomputable | V2-C13, C14 | Implemented (read model and console render tests; real pointer/keyboard/tap interaction is not covered) | `internal/catalog/overview_test.go::TestOverviewCountsDistinctObjectsAcrossSources`, `::TestOverviewInProgressDedupesAgentsNotAttempts`, `internal/console/test/console.test.mjs` (`UI-01 exposes Server, Workspace, Issue and environment on hover, focus and click`, `UI-01 removes finished runs from the home page`, `UI-01 does not turn unavailable run facts into zero`), `tests/acceptance/overview_run_rows_test.go::TestOverviewRunRows__CarryTheDetailFactsTheConsoleRenders`, `::TestOverviewRunRows__CropToTheGrant`, `::TestOverviewWithoutRunFacts__ReadsAsUnavailable`. The former missing numbered case and the missing production title/remote-node facts were closed at the basis. |
| V2-AC13 | A failed sync keeps the source's previous directory | V2-C15 | Implemented | `internal/catalog/sync_test.go::TestManualSyncPublishesTheCompleteDirectory`, `::TestFailedSyncKeepsThePreviousGenerationAndSparesOtherSources`, `::TestRevokedCredentialKeepsTheSnapshotAndBlocksUse`, `::TestSyncBeforeManualRunLeavesTheSourceEmpty`, `internal/catalog/binding_test.go::TestBindingOnATombstonedAgentIsClosed`, `tests/acceptance/sync_directory_retention_test.go::TestTruncatedProjectPage__KeepsEveryObjectOfThePreviousGeneration`, `::TestAutoSyncOff__KeepsTheBindingsAndTheManualSync`, `::TestRevokedCredential__ClosesTheSelectorAndTheWriteEntrance`, `::TestConfirmedDeletion__ReadsBackAsATombstone`. The former truncated-page gap was closed at the basis. |
| V2-AC14 | Runtime edits follow the upstream read-back | V2-C16 | Implemented | `tests/acceptance/tc_bind_03_binding_test.go::TestBindingWrite__SucceedsOnlyAfterUpstreamReadBack`, `::TestBindingWithoutConditionalWrite__SendsNoWrite` and 3 more cases |
| V2-AC15 | Environment verification, drain and retirement keep their boundaries | V2-C17 | Implemented | `tests/acceptance/tc_env_04_environment_test.go::TestUnverifiedEnvironmentTargets__NeverEnterThePool`, `::TestEnvironmentCapLowering__DoesNotForceARerun`, `::TestEnvironmentTreeReplacementTLSRotationAndRevocation__KeepTheirBoundaries` and 6 more cases |
| V2-AC16 | A rule decides only the authorized remote environment | V2-C18, C19 | Implemented | `tests/acceptance/tc_rule_05_rules_test.go::TestRuleSelection__IsScopedToItsSource`, `::TestRulePublish__IsAtomicWhenTheStoreRejectsTheCommit` and 8 more cases |
| V2-AC17 | Publish only after CLI verification | V2-C20, C21 | Implemented | `tests/acceptance/tc_cli_06_release_test.go::TestCLIRelease__PublishesOnlyACompletelyVerifiedSet` and 4 more cases |
| V2-AC18 | Configuration rotation does not leak across domains | V2-C22 | Implemented | `tests/acceptance/tc_cfg_07_config_secret_test.go::TestConfigScopes__AreIsolated`, `::TestInvalidConfigDocuments__AreRefusedBeforeStorage` and 4 more cases |
| V2-AC19 | Preparation and registration failures execute no business work | V2-C08–C12 | Implemented (stub-layer assertions) | `tests/acceptance/tc_job_08_fixed_carrier_test.go::TestFixedJobPrepareFailure__ZeroExecution`, `::TestFixedJobReadyUnknown__IsolatesWithoutFallback`, `::TestFixedJobRegistrationMismatch__ZeroExecution`, `tc_job_09_cli_download_test.go::TestFixedJobDownloadFailure__NamesTheArtifactAndNeverFallsBack`. All are stub-layer assertions; `tc_job_10_separation_test.go::TestIdentity01SeparateFromDisplayName` only judges old-template identity separation and is excluded. |
| V2-AC20 | Independent model discovery is recoverable | V2-C04, C25 | Partial | Current path: `internal/discovery/discovery_test.go::TestDuplicateUpstreamRequestExecutesOnce`, `::TestConcurrentDuplicateWaitsForTheOneExecution`, `::TestSameFingerprintRefreshKeepsGenerationOrdering`, `internal/discovery/rework_test.go::TestReplayOfTheSameUpstreamRequestAfterRevocationIsUnsupported`, `::TestDiscoveryFileStoreWriteFailureKeepsLatest`. `internal/discovery/service.go::Service.recover` fails leftover queued/running requests at startup; that is not a restart-report test. Old/other-path regression: `tests/acceptance/tc_model_09_relay_test.go::TestCatalog01EmptySlotRelaysProbeResultVerbatim`, `tc_model_09_queued_test.go::TestCatalog07QueuedBudgetExhaustedSkipsTheProbe`, `tc_model_09_deadline_test.go::TestCatalog10ProbeBudgetBoundaries`, `tc_model_09_refusal_test.go`. Unproven: associating and reporting the original upstream request after restarting discovery, and "no probe Pod, no business slot" end to end on the current path. |
| V2-AC21 | Runs and maintenance show failures separately | V2-C23, C26 | Partial | Proven: `tests/acceptance/tc_ops_10_cancel_test.go::TestLifecycle03CancelPropagation`, `::TestLifecycle03ConfirmationFollowsTheTerminationFact`, `tc_ops_10_create_failure_test.go`, `tc_ops_10_selfcheck_classification_test.go`, `tc11_remote_maintenance_test.go::TestRemoteMaintenance__RechecksBeforeDelete`. Unproven: tasks that do not depend on a failed Docker/Nix capability still running, switching only when a new Nix generation is ready, and not GCing an unknown partition. |
| V2-AC22 | Development results are deliverable without governance escalation | V2-C24 | Partial (the platform governance surface is undetermined) | Proven by actual scope: `tests/acceptance/tc_auth_11_cluster_scope_test.go::TestForbidden08ClusterObjectScope`, `tc_auth_11_token_lifecycle_test.go`, `tc_rule_05_rules_test.go::TestWorkspaceScopedCredential__CannotMutateRules`, `tc_bind_03_binding_test.go::TestCrossWorkspaceBinding__CannotBeSmuggled`. Undetermined: the Multica governance surface (prompt/skill/permission edits, copying Agents, high-privilege delegation) and equal judgement across entries. |
| V2-AC23 | CLI download throttling does not block control communication | V2-C28 | Partial | `tests/acceptance/tc12_download_isolation_test.go::TestSaturatedCLIDownload__LeavesControlPlaneUntouched` (a second download gets 429 and three local control requests answer inside 1s while the download slot is held) and `tests/acceptance/download_window_test.go::TestControlRequestsAcrossTheDownloadWindow__KeepTheirOwnBudget` (25 heartbeats answer 200 inside their own 250ms deadline while one download is held; the artifact source is read once). Unproven: upstream confirmation of the result inside the configured request timeout, and the full time-window criterion in the design's TC12. |
| V2-AC24 | The session execution posture is reproducible | V2-C08, C12, C30 | Partial | `tests/acceptance/tc_job_11_session_plane_test.go::TestTCJob11FixedRenderCarriesTheSessionPlane`, `::TestTCJob11SessionRelaySocketFitsSunPath`, `internal/jobexec/adapters_test.go::TestReadyRefusesAMismatchedIdentity`. Old-template regression (not positive evidence): `tc_job_11_prepare_self_heal_test.go::TestAuth05PrepareHealsFileOccupiedNodeFacePositions`, `tc_job_11_auth_05_cluster.sh`, `tc_job_11_security_01_cluster.sh`. Unproven: a real session on both endpoint types, remote execution and return to the original domain; whole-Job zero delivery under a real certificate identity error. |
| V2-AC25 | The node repository cache is reused only on the same node and domain | V2-C08, C31 | Missing by design (the V2-C31 implementation gap) | The fixed Job projects no node state root (`internal/jobbuilder/fixed.go::Builder.fixedPodSpec` gives `home`/`attempt-state` as `emptyDir`), so same-node, same-domain bare-repo reuse has no premise on the current path. Old-layout narrow evidence: `tests/acceptance/tc08_node_state_test.go::TestTechMultiWS04NodeStatePartitioned`, `tc11_concurrent_checkout_test.go::TestCache02ConcurrentCheckoutLeavesCacheIntact`; `tc09_cache_01_cluster.sh` compares old marks and timestamps; `tc09_cache_05_cluster.sh` and `tc09_cache_06_cluster.sh` only judge old node affinity; `tc11_cache_02_cluster.sh` judges concurrent `fsck`, not a time point; `tc09_carrier_mark_test.go` only tests script decision logic. |

## Gaps at the basis

### Numbered-case gaps

At the basis commit, none of the three numbered gaps recorded in the
`d442204` census remains. Commit
`2f484dbed1a8113939e97b3997fa4c73485be626` closed them with named cases:

| Design case | Now carried by |
|---|---|
| TC05 | `tests/acceptance/release_impact_test.go` (TC05 header) |
| TC-UI-01 | `tests/acceptance/overview_run_rows_test.go` (TC-UI-01 header) |
| TC-SYNC-02 | `tests/acceptance/sync_directory_retention_test.go` (TC-SYNC-02 header) |

The same commit added the download-window case at
`tests/acceptance/download_window_test.go` (TC12 header). The acceptance census
in `tests/testinfra` and `.github/workflows/pr-check.yml` reads the
line-initial design declaration in each file's header, so the mapping does not
depend on the filename.

### Implementation gaps

| Point | Gap | Evidence |
|---|---|---|
| V2-C31 (with the node sub-items of V2-C08, V2-AC11 and V2-AC25) | The fixed Job projects no approved node state root and sets no cache root; same-node, same-domain bare-repo reuse has no premise | `internal/jobbuilder/builder.go::Builder.Build` uses `renderFixed`; `internal/jobbuilder/fixed.go::Builder.fixedPodSpec` gives `home`/`attempt-state` as `emptyDir` and later appends only configuration and endpoint material |

The former V2-C14 / V2-AC12 gap is closed at the basis: `cmd/foreman/catalog.go`
fills the frozen issue title, the environment and the remote identity, and
`internal/catalog/overview.go::attemptView` passes them through. The tests are
listed above.

### Unproven scenarios

These required scenarios have no checkable evidence at the basis. They are
recorded as unproven, not as failures:

- V2-AC23: upstream confirmation of the result inside the configured request
  timeout; the full time-window criterion.
- V2-AC24: both real endpoint session types with remote execution and return;
  whole-Job zero delivery under a real certificate identity error.
- V2-AC09: the remote work tree's ownership after the Pod moves hosts.
- V2-AC21: distinguishing a Docker/Nix partial failure and switching at a new
  generation.
- V2-AC03: production cold start through the first task, end to end.
- V2-AC04 / V2-AC20: "no probe Pod, no business slot" end to end on the
  current discovery path.
- V2-C25 / V2-AC20: associating and reporting the original upstream request
  after a discovery-service restart; discovery execution gaining no admin
  token or business credential.
- V2-C07: same-domain mutual-exclusion writes and an independent work tree on
  the fixed Job path.
- V2-AC22: the Multica platform governance surface (recorded as undetermined,
  not as a missing implementation).

## Out of scope for this round

The following come from the design's scope page; they are not feature points
and do not derive delivery tasks.

| Item | Source | Note |
|---|---|---|
| Platform Agent prompts, skills, permissions and cross-Server definition distribution | Non-goal | Governed by Multica; Foreman does not take it over (the forbidden face of V2-C24) |
| A general package mirror or a multi-cluster scheduler | Non-goal | CLI distribution serves only authorized Foreman runs (V2-C09, V2-C20) |
| A strong multi-tenant isolation claim | Non-goal | Catalog partitioning and rsbx routing are not strong isolation; untrusted workloads need their own trust boundary (V2-C26) |
| Automatically deploying software on remote hosts or destroying retired host data | Non-goal | Environment registration grants only the agreed connection and maintenance capability (V2-C17, V2-C26) |
| Maintaining the old `foreman-job` image or requiring its same-named entry | Out of scope | Job startup is V2-C08–C12 |
| Per-Project Job templates, initialization scripts, business sidecars | Out of scope | Business dependencies belong to the remote environment |
| Choosing a business execution location by node label or Pod affinity | Out of scope | Node placement only satisfies the rsbx client platform and permission conditions |
| Deploying remote machines with a general SSH administrator credential | Out of scope | The deployer provides rsbxd and the restricted maintenance capability |
| F1–F6 forbidden behaviors | Forbidden | Using rules to change the upstream runtime, preinstalling CLIs in the carrier, delivering after preparation/registration failure, cross-domain config/log leakage, deleting referenced data, probe Pods or faking an empty success are negative criteria, not feature points |

## Undetermined

The Multica governance surface of V2-C24 / V2-AC22 — a development run must not
change prompts, skills or permissions, the approved governor's scope, and equal
judgement across CLI/SDK/direct HTTP/automatic wakeup — is undetermined. The
K8s RBAC and Job-token cases do not judge those upstream governance behaviors.
Do not infer a defect or an implementation from the missing assertion. If any
cited evidence later becomes unreviewable, mark that row undetermined rather
than keeping the old conclusion.
