# 技术验收用例编号迁移记录

迁移负责人：Vulcan。设计依据：`tsic/foreman-design@4b1de39c8de0466bc0a6c6ae33f272645eecb4a4`（`docs/03-acceptance.md` 技术验收清点与旧号迁移豁免）。

本表逐个登记迁移前 139 个 `TC-tech-*` 技术用例标识、原用例文件、处置与去向；一个标识由多个文件承担时逐文件列出。合入后旧号豁免为零：表中不再有编号留在技术验收清点输入中；不匹配 V2 判据的用例保留为独立回归套件，不再声明 TC。

| 原号 | 原用例 | 处置 | 去向 / 理由 |
|---|---|---|---|
| `TC-tech-auth-01` | `tech_auth_01_credential_routing_test.go` | 迁移到 `TC07` | `tc07_credential_routing_test.go` |
| `TC-tech-auth-02` | `tech_auth_02_cross_task_test.go` | 迁移到 `TC07` | `tc07_cross_task_test.go` |
| `TC-tech-auth-03` | `tech_auth_03_credential_isolation_test.go` | 迁移到 `TC07` | `tc07_credential_isolation_test.go` |
| `TC-tech-auth-04` | `tech_auth_04_profile_credential_paths_test.go` | 迁移到 `TC-JOB-11` | `tc_job_11_profile_credential_paths_test.go` |
| `TC-tech-auth-05` | `tech-auth-05-cluster.sh` | 迁移到 `TC-JOB-11` | `tc_job_11_auth_05_cluster.sh` |
| `TC-tech-auth-05` | `tech_auth_05_cluster_carrier_test.go` | 迁移到 `TC-JOB-11` | `tc_job_11_cluster_carrier_test.go` |
| `TC-tech-auth-05` | `tech_auth_05_prepare_self_heal_test.go` | 迁移到 `TC-JOB-11` | `tc_job_11_prepare_self_heal_test.go` |
| `TC-tech-auth-06` | `tech_auth_06_token_lifecycle_test.go` | 迁移到 `TC-AUTH-11` | `tc_auth_11_token_lifecycle_test.go` |
| `TC-tech-auth-07` | `tech_auth_07_unserved_workspace_test.go` | 迁移到 `TC-MODEL-09` | `tc_model_09_unserved_workspace_test.go` |
| `TC-tech-cache-01` | `tech-cache-01-cluster.sh` | 迁移到 `TC09` | `cache_reuse_cluster.sh` |
| `TC-tech-cache-01` | `tech_cache_01_carrier_mark_test.go` | 迁移到 `TC09` | `cache_reuse_carrier_test.go` |
| `TC-tech-cache-01` | `tech_cache_01_reuse_affinity_test.go` | 迁移到 `TC09` | `cache_reuse_affinity_test.go` |
| `TC-tech-cache-02` | `tech-cache-02-cluster.sh` | 迁移到 `TC11` | `cache_partition_fsck_cluster.sh` |
| `TC-tech-cache-02` | `tech_cache_02_carrier_verdict_test.go` | 迁移到 `TC11` | `cache_partition_carrier_test.go` |
| `TC-tech-cache-02` | `tech_cache_02_concurrent_checkout_test.go` | 迁移到 `TC11` | `cache_partition_checkout_test.go` |
| `TC-tech-cache-03` | `tech-cache-03-cluster.sh` | 迁移到 `TC11` | `tc11_cache_03_cluster.sh` |
| `TC-tech-cache-03` | `tech_cache_03_cluster_carrier_test.go` | 迁移到 `TC11` | `tc11_cluster_carrier_test.go` |
| `TC-tech-cache-03` | `tech_cache_03_isolated_test.go` | 迁移到 `TC11` | `tc11_isolated_test.go` |
| `TC-tech-cache-04` | `tech-cache-04-cluster.sh` | 迁移到 `TC11` | `tc11_cache_04_cluster.sh` |
| `TC-tech-cache-04` | `tech_cache_04_agent_state_gc_test.go` | 迁移到 `TC11` | `tc11_agent_state_gc_test.go` |
| `TC-tech-cache-05` | `tech-cache-05-cluster.sh` | 迁移到 `TC09` | `tc09_cache_05_cluster.sh` |
| `TC-tech-cache-05` | `tech_cache_05_session_affinity_test.go` | 迁移到 `TC09` | `tc09_session_affinity_test.go` |
| `TC-tech-cache-05` | `tech_cache_05_session_learning_shared_test.go` | 迁移到 `TC09` | `tc09_session_learning_shared_test.go` |
| `TC-tech-cache-06` | `tech-cache-06-cluster.sh` | 迁移到 `TC09` | `tc09_cache_06_cluster.sh` |
| `TC-tech-cache-06` | `tech_cache_06_session_index_shared_test.go` | 迁移到 `TC09` | `tc09_session_index_shared_test.go` |
| `TC-tech-cache-06` | `tech_cache_06_single_key_test.go` | 迁移到 `TC09` | `tc09_single_key_test.go` |
| `TC-tech-cache-07` | `tech_cache_07_cache_bytes_test.go` | 迁移到 `TC11` | `tc11_cache_bytes_test.go` |
| `TC-tech-cache-08` | `tech_cache_08_skill_cache_gc_test.go` | 迁移到 `TC08` | `tc08_skill_cache_gc_test.go` |
| `TC-tech-catalog-01` | `tech_catalog_01_relay_test.go` | 迁移到 `TC-MODEL-09` | `tc_model_09_relay_test.go` |
| `TC-tech-catalog-01` | `tech_catalog_01_round_sweep_test.go` | 迁移到 `TC-MODEL-09` | `tc_model_09_round_sweep_test.go` |
| `TC-tech-catalog-02` | `tech_catalog_02_budget_expiry_test.go` | 迁移到 `TC04` | `tc04_budget_expiry_test.go` |
| `TC-tech-catalog-03` | `tech_catalog_03_idempotence_test.go` | 迁移到 `TC04` | `tc04_idempotence_test.go` |
| `TC-tech-catalog-04` | `tech_catalog_04_task_source_boundary_test.go` | 迁移到 `TC10` | `tc10_task_source_boundary_test.go` |
| `TC-tech-catalog-05` | `tech_catalog_05_missing_job_labels_test.go` | 迁移到 `TC-MODEL-09` | `tc_model_09_missing_job_labels_test.go` |
| `TC-tech-catalog-05` | `tech_catalog_05_probe_isolation_test.go` | 迁移到 `TC-MODEL-09` | `tc_model_09_probe_isolation_test.go` |
| `TC-tech-catalog-06` | `tech_catalog_06_zero_parse_test.go` | 迁移到 `TC10` | `tc10_zero_parse_test.go` |
| `TC-tech-catalog-07` | `tech_catalog_07_queued_test.go` | 迁移到 `TC-MODEL-09` | `tc_model_09_queued_test.go` |
| `TC-tech-catalog-08` | `tech_catalog_08_sweep_test.go` | 迁移到 `TC11` | `tc11_sweep_test.go` |
| `TC-tech-catalog-09` | `tech_catalog_09_literal_faces_test.go` | 迁移到 `TC-MODEL-09` | `tc_model_09_literal_faces_test.go` |
| `TC-tech-catalog-10` | `tech_catalog_10_deadline_test.go` | 迁移到 `TC-MODEL-09` | `tc_model_09_deadline_test.go` |
| `TC-tech-catalog-11` | `tech_catalog_11_session_invalidation_test.go` | 迁移到 `TC07` | `tc07_session_invalidation_test.go` |
| `TC-tech-claim-01` | `tech_claim_01_legacy_fallback_test.go` | 迁移到 `TC06` | `tc06_legacy_fallback_test.go` |
| `TC-tech-claim-02` | `tech_claim_02_invalid_task_id_test.go` | 迁移到 `TC06` | `tc06_invalid_task_id_test.go` |
| `TC-tech-concurrency-01` | `tech_concurrency_01_inflight_test.go` | 迁移到 `TC06` | `tc06_inflight_test.go` |
| `TC-tech-delivery-01` | `tech_delivery_01_unconfirmed_test.go` | 迁移到 `TC06` | `tc06_unconfirmed_test.go` |
| `TC-tech-delivery-02` | `tech_delivery_02_observation_test.go` | 迁移到 `TC06` | `tc06_observation_test.go` |
| `TC-tech-forbidden-01` | `tech_forbidden_01_upstream_artifact_test.go` | 迁移到 `TC-JOB-10` | `tc_job_10_upstream_artifact_test.go` |
| `TC-tech-forbidden-02` | `tech_forbidden_02_identity_uniqueness_test.go` | 迁移到 `TC-JOB-10` | `tc_job_10_identity_uniqueness_test.go` |
| `TC-tech-forbidden-03` | `tech_forbidden_03_no_server_credentials_test.go` | 迁移到 `TC07` | `tc07_no_server_credentials_test.go` |
| `TC-tech-forbidden-03` | `tech_forbidden_03_payload_face_census_test.go` | 迁移到 `TC07` | `payload_face_census_test.go` |
| `TC-tech-forbidden-04` | `tech_forbidden_04_reference_template_privilege_test.go` | 迁移到 `TC-JOB-11` | `tc_job_11_reference_template_privilege_test.go` |
| `TC-tech-forbidden-05` | `tech_forbidden_05_job_server_address_test.go` | 迁移到 `TC03` | `tc03_job_server_address_test.go` |
| `TC-tech-forbidden-06` | `tech_forbidden_06_protocol_fields_test.go` | 迁移到 `TC10` | `tc10_protocol_fields_test.go` |
| `TC-tech-forbidden-08` | `tech_forbidden_08_cluster_scope_test.go` | 迁移到 `TC-AUTH-11` | `tc_auth_11_cluster_scope_test.go` |
| `TC-tech-forbidden-09` | `tech_forbidden_09_zero_parse_test.go` | 迁移到 `TC10` | `tc10_forbidden_09_zero_parse_test.go` |
| `TC-tech-forbidden-10` | `tech_forbidden_10_authority_state_test.go` | 迁移到 `TC06` | `tc06_authority_state_test.go` |
| `TC-tech-forward-01` | `tech_forward_01_passthrough_fields_test.go` | 迁移到 `TC10` | `tc10_passthrough_fields_test.go` |
| `TC-tech-forward-02` | `tech_forward_02_pending_queue_test.go` | 迁移到 `TC06` | `tc06_pending_queue_test.go` |
| `TC-tech-forward-03` | `tech_forward_03_fidelity_test.go` | 迁移到 `TC10` | `tc10_fidelity_test.go` |
| `TC-tech-forward-04` | `tech_forward_04_header_fidelity_test.go` | 迁移到 `TC10` | `tc10_header_fidelity_test.go` |
| `TC-tech-forward-05` | `tech_forward_05_label_syntax_test.go` | 迁移到 `TC06` | `tc06_label_syntax_test.go` |
| `TC-tech-forward-05` | `tech_forward_05_pending_carrier_test.go` | 迁移到 `TC06` | `tc06_pending_carrier_test.go` |
| `TC-tech-forward-06` | `tech_forward_06_permanent_rejection_test.go` | 迁移到 `TC06` | `tc06_permanent_rejection_test.go` |
| `TC-tech-forward-07` | `tech_forward_07_carrier_unbacked_test.go` | 迁移到 `TC06` | `tc06_carrier_unbacked_test.go` |
| `TC-tech-forward-08` | `tech_forward_08_failure_semantics_test.go` | 迁移到 `TC10` | `tc10_failure_semantics_test.go` |
| `TC-tech-forward-09` | `tech_forward_09_queue_bound_test.go` | 迁移到 `TC06` | `tc06_queue_bound_test.go` |
| `TC-tech-forward-10` | `tech_forward_10_verdict_write_failure_test.go` | 迁移到 `TC06` | `tc06_verdict_write_failure_test.go` |
| `TC-tech-identity-01` | `tech_identity_01_separation_test.go` | 迁移到 `TC-JOB-10` | `tc_job_10_separation_test.go` |
| `TC-tech-job-04` | `tech-job-04-cluster.sh` | 迁移到 `TC03` | `tc03_no_issue_context_cluster.sh` |
| `TC-tech-job-04` | `tech_job_04_no_issue_context_test.go` | 迁移到 `TC03` | `tc03_no_issue_context_test.go` |
| `TC-tech-job-08` | `tech_job_08_omp_provision_test.go` | 迁移到 `TC-JOB-08` | `tc_job_08_omp_provision_test.go` |
| `TC-tech-job-09` | `tech-job-09-cluster.sh` | 迁移到 `TC-OPS-10` | `tc_ops_10_cluster.sh` |
| `TC-tech-job-09` | `tech_job_09_cluster_carrier_test.go` | 迁移到 `TC-OPS-10` | `tc_ops_10_cluster_carrier_test.go` |
| `TC-tech-job-09` | `tech_job_09_pid1_dumb_init_test.go` | 迁移到 `TC-OPS-10` | `tc_ops_10_pid1_dumb_init_test.go` |
| `TC-tech-lease-01` | `tech_lease_01_renewal_test.go` | 迁移到 `TC06` | `tc06_renewal_test.go` |
| `TC-tech-lifecycle-01` | `tech_lifecycle_01_end_to_end_test.go` | 迁移到 `TC03` | `tc03_end_to_end_test.go` |
| `TC-tech-lifecycle-01` | `tech_lifecycle_01_start_conflict_test.go` | 迁移到 `TC03` | `tc03_start_conflict_test.go` |
| `TC-tech-lifecycle-02` | `tech_lifecycle_02_terminal_body_test.go` | 迁移到 `TC10` | `tc10_terminal_body_test.go` |
| `TC-tech-lifecycle-03` | `tech_lifecycle_03_cancel_test.go` | 迁移到 `TC-OPS-10` | `tc_ops_10_cancel_test.go` |
| `TC-tech-mapping-01` | `tech_mapping_01_projection_test.go` | 迁移到 `TC06` | `tc06_projection_test.go` |
| `TC-tech-mapping-01` | `tech_mapping_01_terminal_immutability_test.go` | 迁移到 `TC06` | `tc06_terminal_immutability_test.go` |
| `TC-tech-multi-01` | `tech_multi_01_cross_instance_credentials_test.go` | 迁移到 `TC07` | `tc07_cross_instance_credentials_test.go` |
| `TC-tech-multi-02` | `tech_multi_02_cross_instance_delivery_test.go` | 迁移到 `TC06` | `tc06_cross_instance_delivery_test.go` |
| `TC-tech-multi-03` | `tech_multi_03_global_inflight_test.go` | 迁移到 `TC06` | `tc06_global_inflight_test.go` |
| `TC-tech-multi-04` | `tech_multi_04_control_plane_takeover_test.go` | 迁移到 `TC06` | `tc06_control_plane_takeover_test.go` |
| `TC-tech-multi-05` | `tech_multi_05_shared_state_outage_test.go` | 迁移到 `TC10` | `tc10_shared_state_outage_test.go` |
| `TC-tech-multi-06` | `tech_multi_06_shared_state_loss_test.go` | 迁移到 `TC06` | `tc06_shared_state_loss_test.go` |
| `TC-tech-multi-07` | `tech_multi_07_single_dispatch_test.go` | 迁移到 `TC06` | `tc06_single_dispatch_test.go` |
| `TC-tech-multi-08` | `tech_multi_08_shared_state_test.go` | 迁移到 `TC06` | `tc06_shared_state_test.go` |
| `TC-tech-multi-09` | `tech_multi_09_takeover_window_test.go` | 迁移到 `TC06` | `tc06_takeover_window_test.go` |
| `TC-tech-multi-10` | `tech_multi_10_settle_no_result_test.go` | 迁移到 `TC06` | `tc06_settle_no_result_test.go` |
| `TC-tech-multi-11` | `tech_multi_11_availability_judgment_test.go` | 迁移到 `TC10` | `tc10_availability_judgment_test.go` |
| `TC-tech-multi-11` | `tech_multi_11_caller_budget_boundary_test.go` | 迁移到 `TC10` | `tc10_caller_budget_boundary_test.go` |
| `TC-tech-multi-12` | `tech_multi_12_availability_judgment_test.go` | 迁移到 `TC10` | `tc10_multi_12_availability_judgment_test.go` |
| `TC-tech-multi-13` | `tech_multi_13_shutdown_deregistration_test.go` | 迁移到 `TC10` | `tc10_shutdown_deregistration_test.go` |
| `TC-tech-multi-14` | `tech_multi_14_two_replica_startup_test.go` | 迁移到 `TC06` | `tc06_two_replica_startup_test.go` |
| `TC-tech-multi-15` | `tech_multi_15_data_loss_slot_recovery_test.go` | 迁移到 `TC06` | `tc06_data_loss_slot_recovery_test.go` |
| `TC-tech-multiws-01` | `tech_multiws_01_parallel_chains_test.go` | 迁移到 `TC08` | `tc08_parallel_chains_test.go` |
| `TC-tech-multiws-02` | `tech_multiws_02_cross_workspace_test.go` | 迁移到 `TC08` | `tc08_cross_workspace_test.go` |
| `TC-tech-multiws-02` | `tech_multiws_02_source_isolation_test.go` | 迁移到 `TC08` | `tc08_source_isolation_test.go` |
| `TC-tech-multiws-03` | `tech_multiws_03_truth_faces_test.go` | 迁移到 `TC08` | `tc08_truth_faces_test.go` |
| `TC-tech-multiws-04` | `tech_multiws_04_node_state_test.go` | 迁移到 `TC08` | `tc08_node_state_test.go` |
| `TC-tech-multiws-05` | `tech_multiws_05_two_level_budget_test.go` | 迁移到 `TC06` | `tc06_two_level_budget_test.go` |
| `TC-tech-multiws-06` | `tech_multiws_06_credential_failure_test.go` | 迁移到 `TC08` | `tc08_credential_failure_test.go` |
| `TC-tech-multiws-07` | `tech_multiws_07_probe_scope_test.go` | 迁移到 `TC03` | `tc03_probe_scope_test.go` |
| `TC-tech-multiws-09` | `tech_multiws_09_discovery_test.go` | 迁移到 `TC03` | `tc03_discovery_test.go` |
| `TC-tech-multiws-10` | `tech_multiws_10_narrowing_test.go` | 迁移到 `TC03` | `tc03_narrowing_test.go` |
| `TC-tech-multiws-11` | `tech_multiws_11_discovery_failure_test.go` | 迁移到 `TC03` | `tc03_discovery_failure_test.go` |
| `TC-tech-multiws-12` | `tech_multiws_12_identity_rows_test.go` | 迁移到 `TC03` | `tc03_identity_rows_test.go` |
| `TC-tech-multiws-13` | `tech_multiws_13_global_only_budget_test.go` | 迁移到 `TC06` | `tc06_global_only_budget_test.go` |
| `TC-tech-multiws-14` | `tech_multiws_14_value_domain_test.go` | 迁移到 `TC06` | `tc06_value_domain_test.go` |
| `TC-tech-multiws-15` | `tech_multiws_15_c17_answer_test.go` | 迁移到 `TC03` | `tc03_c17_answer_test.go` |
| `TC-tech-multiws-16` | `tech_multiws_16_workspace_id_charset_test.go` | 迁移到 `TC03` | `tc03_workspace_id_charset_test.go` |
| `TC-tech-observability-01` | `tech_observability_01_metrics_test.go` | 迁移到 `TC-OPS-10` | `tc_ops_10_metrics_test.go` |
| `TC-tech-observability-02` | `tech_observability_02_task_chain_test.go` | 迁移到 `TC-OPS-10` | `tc_ops_10_task_chain_test.go` |
| `TC-tech-observability-03` | `tech_observability_03_create_failure_test.go` | 迁移到 `TC-OPS-10` | `tc_ops_10_create_failure_test.go` |
| `TC-tech-ops-01` | `tech_ops_01_config_error_liveness_test.go` | 迁移到 `TC-OPS-10` | `tc_ops_10_config_error_liveness_test.go` |
| `TC-tech-ops-02` | `tech_ops_02_liveness_surface_test.go` | 迁移到 `TC-OPS-10` | `tc_ops_10_liveness_surface_test.go` |
| `TC-tech-protocol-01` | `tech_protocol_01_registration_heartbeat_test.go` | 迁移到 `TC03` | `tc03_registration_heartbeat_test.go` |
| `TC-tech-protocol-02` | `tech_protocol_02_daemon_face_census_test.go` | 迁移到 `TC10` | `tc10_daemon_face_census_test.go` |
| `TC-tech-protocol-03` | `tech_protocol_03_local_body_limit_test.go` | 迁移到 `TC10` | `tc10_local_body_limit_test.go` |
| `TC-tech-provenance-01` | `tech-provenance-01-cluster.sh` | 迁移到 `TC-JOB-10` | `tc_job_10_provenance_cluster.sh` |
| `TC-tech-provenance-01` | `tech_provenance_01_cli_artifact_test.go` | 迁移到 `TC-JOB-10` | `tc_job_10_cli_artifact_test.go` |
| `TC-tech-recovery-01` | `tech_recovery_01_job_failure_compensation_test.go` | 迁移到 `TC06` | `tc06_job_failure_compensation_test.go` |
| `TC-tech-recovery-02` | `tech_recovery_02_attribution_test.go` | 迁移到 `TC10` | `tc10_attribution_test.go` |
| `TC-tech-recovery-03` | `tech_recovery_03_partition_suspect_test.go` | 迁移到 `TC10` | `tc10_partition_suspect_test.go` |
| `TC-tech-recovery-04` | `tech_recovery_04_same_name_predecessor_test.go` | 迁移到 `TC06` | `tc06_same_name_predecessor_test.go` |
| `TC-tech-recovery-05` | `tech_recovery_05_degraded_release_test.go` | 迁移到 `TC10` | `tc10_degraded_release_test.go` |
| `TC-tech-restart-01` | `tech_restart_01_adoption_test.go` | 迁移到 `TC06` | `tc06_adoption_test.go` |
| `TC-tech-restart-01` | `tech_restart_01_projection_test.go` | 迁移到 `TC06` | `tc06_restart_01_projection_test.go` |
| `TC-tech-restart-01` | `tech_restart_01_resume_claim_test.go` | 迁移到 `TC06` | `resume_claim_test.go` |
| `TC-tech-runtime-profile-01` | `tech_runtime_profile_01_test.go` | 迁移到 `TC03` | `tc03_runtime_profile_test.go` |
| `TC-tech-security-01` | `tech-security-01-cluster.sh` | 迁移到 `TC-JOB-11` | `tc_job_11_security_01_cluster.sh` |
| `TC-tech-security-01` | `tech_security_01_permission_boundary_test.go` | 迁移到 `TC-JOB-11` | `tc_job_11_permission_boundary_test.go` |
| `TC-tech-skillcache-01` | `tech_skillcache_01_hit_test.go` | 迁移到 `TC08` | `tc08_hit_test.go` |
| `TC-tech-skillcache-02` | `tech_skillcache_02_key_test.go` | 迁移到 `TC08` | `tc08_key_test.go` |
| `TC-tech-skillcache-03` | `tech_skillcache_03_refresh_test.go` | 迁移到 `TC08` | `tc08_refresh_test.go` |
| `TC-tech-skillcache-04` | `tech_skillcache_04_degrade_test.go` | 迁移到 `TC08` | `tc08_degrade_test.go` |
| `TC-tech-skillcache-05` | `tech_skillcache_05_degradation_test.go` | 迁移到 `TC08` | `tc08_degradation_test.go` |
| `TC-tech-skillcache-06` | `tech_skillcache_06_bounds_test.go` | 迁移到 `TC08` | `tc08_bounds_test.go` |
| `TC-tech-startup-01` | `tech_startup_01_catalog_disabled_test.go` | 迁移到 `TC04` | `tc04_catalog_disabled_test.go` |
| `TC-tech-startup-02` | `tech_startup_02_declaration_test.go` | 迁移到 `TC03` | `tc03_declaration_test.go` |
| `TC-tech-startup-03` | `tech_startup_03_attribution_test.go` | 迁移到 `TC-MODEL-09` | `tc_model_09_attribution_test.go` |
| `TC-tech-startup-03` | `tech_startup_03_fail_test.go` | 迁移到 `TC-MODEL-09` | `tc_model_09_fail_test.go` |
| `TC-tech-startup-03` | `tech_startup_03_refusal_test.go` | 迁移到 `TC-MODEL-09` | `tc_model_09_refusal_test.go` |
| `TC-tech-startup-04` | `tech_startup_04_relay_test.go` | 迁移到 `TC-MODEL-09` | `tc_model_09_startup_04_relay_test.go` |
| `TC-tech-startup-05` | `tech_startup_02_declaration_test.go`（与 startup-02 共用用例文件） | 迁移到 `TC03` | `tc03_declaration_test.go` |
| `TC-tech-startup-06` | `tech_startup_06_selfcheck_classification_test.go` | 迁移到 `TC-OPS-10` | `tc_ops_10_selfcheck_classification_test.go` |
| `TC-tech-workspace-state-01` | `tech_workspace_state_01_test.go` | 迁移到 `TC08` | `tc08_workspace_state_test.go` |
| `TC-tech-ws-01` | `tech_ws_01_control_channel_test.go` | 迁移到 `TC10` | `tc10_control_channel_test.go` |
| `TC-tech-forbidden-07` | `tech_forbidden_07_design_repo_state_test.go` | 退役 | 仓库守卫面：设计仓状态扫描不属于 V2 技术验收用例，原守卫用例随旧验收面退役 |
| `TC-tech-job-01` | `tech_job_01_baseline_test.go` | 保留为回归 | V2 以固定 rsbx 载体与执行适配器替代参考模板基线，模板回归不属于 V2 技术验收；文件改为 `regression_job_01_baseline_test.go`，不再作为技术 TC 清点输入 |
| `TC-tech-job-05` | `tech_job_05_template_verbatim_test.go` | 保留为回归 | V2 明确不允许逐 Project 自定义 Job 模板，模板逐字回归不属于 V2 技术验收；文件改为 `regression_job_05_template_verbatim_test.go`，不再作为技术 TC 清点输入 |
| `TC-tech-job-06` | `tech_job_06_deploy_required_volume_test.go / tech_job_06_startup_failures_test.go` | 保留为回归 | 模板装载与启动门属于已退役的模板模型，不属于 V2 技术验收；文件改为 `regression_job_06_deploy_required_volume_test.go`、`regression_job_06_startup_failures_test.go`，不再作为技术 TC 清点输入 |
| `TC-tech-job-07` | `tech_job_07_risk_disclosure_test.go` | 保留为回归 | 模板/策略风险披露的文档面随模板模型退役；文件改为 `regression_job_07_risk_disclosure_test.go`，不再作为技术 TC 清点输入 |
| `TC-tech-job-10` | `tech_job_10_policy_tiers_test.go` | 保留为回归 | V2 以固定载体与统一适配器替代 Job 策略表，策略层级不属于 V2 技术验收；文件改为 `regression_job_10_policy_tiers_test.go`，不再作为技术 TC 清点输入 |
| `TC-tech-job-11` | `tech_job_11_resource_axis_test.go` | 保留为回归 | Job 策略资源轴随策略表退役；文件改为 `regression_job_11_resource_axis_test.go`，不再作为技术 TC 清点输入 |
| `TC-tech-job-12` | `tech_job_12_capability_axis_test.go` | 保留为回归 | Job 策略能力轴随策略表退役；文件改为 `regression_job_12_capability_axis_test.go`，不再作为技术 TC 清点输入 |
| `TC-tech-job-13` | `tech_job_13_policy_loading_test.go` | 保留为回归 | Job 策略文件装载随策略表退役；文件改为 `regression_job_13_policy_loading_test.go`，不再作为技术 TC 清点输入 |
| `TC-tech-job-14` | `tech_job_14_policy_scope_test.go` | 保留为回归 | Job 策略注入范围随策略表退役；文件改为 `regression_job_14_policy_scope_test.go`，不再作为技术 TC 清点输入 |
| `TC-tech-name-01` | `tech_name_01_sources_test.go` | 保留为回归 | V2 不再为业务模板定义 Job 显示名来源，命名面不属于 V2 技术验收；文件改为 `regression_name_01_sources_test.go`，不再作为技术 TC 清点输入 |
| `TC-tech-name-02` | `tech_name_02_normalization_test.go` | 保留为回归 | V2 不再为业务模板定义名称规范化规则；文件改为 `regression_name_02_normalization_test.go`，不再作为技术 TC 清点输入 |
| `TC-tech-node-selector-01` | `tech_node_selector_01_axis_test.go` | 保留为回归 | V2 明确不按节点标签或 Pod 亲和性选择执行位置；文件改为 `regression_node_selector_01_axis_test.go`，不再作为技术 TC 清点输入 |
| `TC-tech-ownership-01` | `tech_ownership_01_forced_keys_test.go` | 保留为回归 | 模板标签所有权随模板模型退役；文件改为 `regression_ownership_01_forced_keys_test.go`，不再作为技术 TC 清点输入 |
| `TC-tech-pipeline-01` | `tech_pipeline_01_order_test.go` | 保留为回归 | 模板渲染顺序随模板模型退役；文件改为 `regression_pipeline_01_order_test.go`，不再作为技术 TC 清点输入 |
| `TC-tech-policy-keys-01` | `tech_policy_keys_01_resolution_test.go` | 保留为回归 | Job 策略键解析随策略表退役；文件改为 `regression_policy_keys_01_resolution_test.go`，不再作为技术 TC 清点输入 |
| `TC-tech-policy-workspace-keys-01` | `tech_policy_workspace_keys_01_test.go` | 保留为回归 | Job 策略分区键随策略表退役；文件改为 `regression_policy_workspace_keys_01_test.go`，不再作为技术 TC 清点输入 |
| `TC-tech-project-identity-01` | `tech_project_identity_01_sources_test.go` | 保留为回归 | 旧 Job 策略的 Project 身份解析面随策略表退役；文件改为 `regression_project_identity_01_sources_test.go`，不再作为技术 TC 清点输入 |
| `TC-tech-multiws-08` | `tech_multiws_08_template_render_test.go` | 保留为回归 | 逐 Job 模板的 workspace 占位替换随模板模型退役；文件改为 `regression_multiws_08_template_render_test.go`，不再作为技术 TC 清点输入 |
