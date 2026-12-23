-- cobox v0.1.0 initial ledger schema.

CREATE TABLE deployment (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    instance TEXT NOT NULL UNIQUE,
    namespace TEXT NOT NULL,
    release TEXT NOT NULL,
    checkout_path TEXT NOT NULL,
    revision TEXT,
    branch TEXT,
    kind TEXT NOT NULL CHECK (kind IN ('adopted', 'registered', 'cobox')),
    state TEXT NOT NULL CHECK (
        state IN ('unknown', 'starting', 'ready', 'degraded', 'stopping', 'gone',
                  'retained', 'paused')
    ),
    owner TEXT NOT NULL,
    protected INTEGER NOT NULL DEFAULT 0,
    tilt_port INTEGER,
    control_plane_port INTEGER,
    tilt_pid INTEGER,
    unit_name TEXT,
    app_host TEXT NOT NULL,
    base_url TEXT NOT NULL,
    product_db TEXT,
    lash_db TEXT,
    fixture_id TEXT,
    keep_data INTEGER NOT NULL DEFAULT 0,
    created_at TEXT NOT NULL,
    last_seen_at TEXT,
    ready_at TEXT,
    notes TEXT,
    fork_created INTEGER NOT NULL DEFAULT 0,
    checkout_revision TEXT,
    build_identity TEXT,
    fixture_state_path TEXT,
    target_migrations_tree TEXT,
    target_identity TEXT,
    configuration_fingerprint TEXT,
    deploy_unit_name TEXT,
    fork_tool TEXT,
    retained_fixture_id TEXT,
    expires_at TEXT,
    tilt_attached INTEGER NOT NULL DEFAULT 1 CHECK (tilt_attached IN (0, 1)),
    last_used_at TEXT,
    head_commit TEXT,
    pushed INTEGER,
    pr_number INTEGER,
    pinned INTEGER NOT NULL DEFAULT 0 CHECK (pinned IN (0, 1)),
    pin_changed_at TEXT,
    pin_changed_by TEXT,
    build_mode TEXT NOT NULL DEFAULT 'unknown'
        CHECK (build_mode IN ('fastbuild', 'release', 'unknown')),
    fixture_verification TEXT
        CHECK (fixture_verification IN ('pending', 'ok', 'failed')),
    fixture_verification_reason TEXT,
    databases TEXT NOT NULL DEFAULT '{}',
    ports TEXT NOT NULL DEFAULT '{}',
    qdrant TEXT,
    app_contract INTEGER,
    recorded_ingress_url TEXT,
    configuration_default INTEGER,
    app TEXT,
    adapter_unknown INTEGER NOT NULL DEFAULT 0,
    legacy_ingress_url TEXT,
    stack_command TEXT,
    retarget_progress TEXT,
    adapter_unknown_sources TEXT NOT NULL DEFAULT '{}',
    readiness_state TEXT,
    provision_databases TEXT NOT NULL DEFAULT '[]',
    uid TEXT,
    taken_from_daemon TEXT,
    taken_from_incarnation TEXT,
    takeover_abandoned TEXT,
    waiting TEXT,
    readiness_failure TEXT,
    readiness_reason TEXT,
    supervisor_state TEXT,
    supervisor_reason TEXT,
    supervisor_checked_at TEXT,
    supervisor_lost_at TEXT,
    readiness_checked_at TEXT,
    readiness_boot_id TEXT,
    degraded_at TEXT,
    runtime TEXT NOT NULL DEFAULT 'kubernetes'
        CHECK (runtime IN ('kubernetes', 'host', 'container')),
    postgres_store TEXT,
    qdrant_store TEXT
);

CREATE TABLE deployment_pause (
    deployment_instance TEXT PRIMARY KEY
        REFERENCES deployment(instance) ON DELETE CASCADE,
    unit_name TEXT,
    replicas TEXT,
    cronjobs TEXT,
    started_at TEXT NOT NULL,
    completed_at TEXT
);

CREATE TABLE deployment_prepared_state (
    deployment_instance TEXT NOT NULL
        REFERENCES deployment(instance) ON DELETE CASCADE,
    suite_id TEXT NOT NULL,
    materialization_id TEXT NOT NULL,
    recipe TEXT NOT NULL,
    state_path TEXT NOT NULL,
    revision TEXT NOT NULL,
    prepared_at TEXT NOT NULL,
    verified_at TEXT NOT NULL,
    PRIMARY KEY (deployment_instance, suite_id, materialization_id)
);
CREATE INDEX deployment_prepared_state_suite_idx
    ON deployment_prepared_state(suite_id, materialization_id);

CREATE TABLE deployment_provision_namespace (
    deployment_instance TEXT PRIMARY KEY
        REFERENCES deployment(instance) ON DELETE CASCADE,
    deployment_uid TEXT NOT NULL,
    namespace TEXT NOT NULL
);

CREATE TABLE deployment_volume (
    deployment_instance TEXT NOT NULL,
    deployment_uid TEXT NOT NULL,
    volume_name TEXT NOT NULL,
    mount_path TEXT,
    cow_root TEXT NOT NULL,
    driver TEXT NOT NULL,
    path TEXT NOT NULL,
    data_path TEXT NOT NULL,
    size_bytes INTEGER,
    file_count INTEGER,
    source_fixture_id TEXT,
    backend TEXT NOT NULL,
    warning TEXT,
    zfs_dataset TEXT,
    created_at TEXT NOT NULL,
    PRIMARY KEY (deployment_uid, volume_name)
);
CREATE INDEX deployment_volume_instance_idx ON deployment_volume(deployment_instance);

CREATE TABLE lease (
    id TEXT PRIMARY KEY,
    deployment_instance TEXT NOT NULL REFERENCES deployment(instance) ON DELETE CASCADE,
    owner TEXT NOT NULL,
    purpose TEXT,
    created_at TEXT NOT NULL,
    expires_at TEXT NOT NULL,
    heartbeat_at TEXT NOT NULL,
    released_at TEXT,
    ttl_seconds REAL NOT NULL DEFAULT 0
);
CREATE INDEX lease_deployment_idx ON lease(deployment_instance);
CREATE INDEX lease_expiry_idx ON lease(expires_at) WHERE released_at IS NULL;

CREATE TABLE fixture (
    id TEXT PRIMARY KEY,
    corpus TEXT NOT NULL,
    identity TEXT NOT NULL,
    source_rev TEXT,
    migrations_tree TEXT,
    state TEXT NOT NULL CHECK (state IN (
        'building', 'ready', 'failed', 'retired',
        'removing', 'discarding', 'removing-templates:building',
        'removing-templates:ready', 'removing-templates:failed', 'removing-templates:retired'
    )),
    product_template_db TEXT,
    lash_template_db TEXT,
    artifacts_dir TEXT,
    built_from_instance TEXT,
    created_at TEXT NOT NULL,
    ready_at TEXT,
    size_bytes INTEGER,
    notes TEXT,
    provenance TEXT NOT NULL DEFAULT 'build' CHECK (provenance IN ('build', 'capture')),
    job_id TEXT,
    template_databases TEXT NOT NULL DEFAULT '{}',
    owner TEXT,
    owner_url TEXT,
    inputs TEXT,
    inputs_summary TEXT,
    app TEXT,
    postgres_store TEXT,
    qdrant_store TEXT
);
CREATE UNIQUE INDEX fixture_pending_build_idx ON fixture(
    corpus,
    identity,
    CASE WHEN instr(identity, ':')=0 OR substr(identity,1,8)='unknown:'
         THEN source_rev ELSE '' END,
    inputs
)
    WHERE state='building' AND provenance='build' AND inputs IS NOT NULL;
CREATE UNIQUE INDEX fixture_pending_capture_idx ON fixture(corpus)
    WHERE state='building' AND provenance='capture';
CREATE INDEX idx_fixture_job_id ON fixture(job_id);

CREATE TABLE fixture_borrow (
    id TEXT PRIMARY KEY,
    fixture_id TEXT NOT NULL REFERENCES fixture(id),
    borrower TEXT NOT NULL,
    created_at TEXT NOT NULL,
    expires_at TEXT NOT NULL
);
CREATE INDEX fixture_borrow_live ON fixture_borrow(fixture_id, expires_at);

CREATE TABLE fixture_build_deployment (
    deployment_instance TEXT PRIMARY KEY REFERENCES deployment(instance) ON DELETE CASCADE,
    fixture_id TEXT NOT NULL REFERENCES fixture(id) ON DELETE CASCADE,
    job_id TEXT NOT NULL,
    resume_count INTEGER NOT NULL DEFAULT 0
);

CREATE TABLE fixture_receipt (
    fixture_id TEXT NOT NULL REFERENCES fixture(id) ON DELETE CASCADE,
    target_migrations_tree TEXT NOT NULL,
    target_identity TEXT NOT NULL,
    verified_at TEXT NOT NULL,
    result TEXT NOT NULL CHECK (result IN ('ok', 'failed')),
    details TEXT NOT NULL,
    PRIMARY KEY (fixture_id, target_migrations_tree, target_identity)
);
CREATE INDEX fixture_receipt_fixture_idx
    ON fixture_receipt(fixture_id, verified_at DESC);

CREATE TABLE fixture_volume (
    fixture_id TEXT NOT NULL,
    volume_name TEXT NOT NULL,
    mount_path TEXT,
    cow_root TEXT NOT NULL,
    driver TEXT NOT NULL,
    path TEXT NOT NULL,
    data_path TEXT NOT NULL,
    size_bytes INTEGER NOT NULL,
    file_count INTEGER NOT NULL,
    backend TEXT NOT NULL,
    immutability TEXT NOT NULL,
    warning TEXT,
    zfs_snapshot TEXT,
    created_at TEXT NOT NULL,
    PRIMARY KEY (fixture_id, volume_name)
);
CREATE INDEX fixture_volume_fixture_idx ON fixture_volume(fixture_id);

CREATE TABLE volume_intent (
    id TEXT PRIMARY KEY,
    kind TEXT NOT NULL CHECK (kind IN ('deployment', 'fixture')),
    owner_id TEXT NOT NULL,
    instance TEXT,
    volume_name TEXT NOT NULL,
    cow_root TEXT NOT NULL,
    driver TEXT NOT NULL,
    wrapper_path TEXT NOT NULL,
    source_fixture_id TEXT,
    pid INTEGER NOT NULL,
    process_start TEXT NOT NULL,
    boot_id TEXT NOT NULL,
    recorded_at TEXT NOT NULL
);
CREATE INDEX volume_intent_owner_idx ON volume_intent(kind, owner_id);

CREATE TABLE fork_intent (
    id TEXT PRIMARY KEY,
    instance TEXT NOT NULL,
    app TEXT NOT NULL,
    fork_tool TEXT NOT NULL,
    deployment_uid TEXT,
    pid INTEGER NOT NULL,
    process_start TEXT NOT NULL,
    boot_id TEXT NOT NULL,
    recorded_at TEXT NOT NULL,
    tool_pid INTEGER,
    tool_start TEXT,
    checkout_path TEXT,
    recovery_error TEXT
);
CREATE INDEX fork_intent_instance_idx ON fork_intent(instance);

CREATE TABLE job (
    id TEXT PRIMARY KEY,
    class TEXT NOT NULL,
    owner TEXT NOT NULL,
    argv TEXT NOT NULL,
    cwd TEXT,
    env_keys TEXT NOT NULL,
    state TEXT NOT NULL CHECK (
        state IN ('queued', 'launching', 'running', 'succeeded', 'failed', 'cancelled')
    ),
    unit_name TEXT,
    pid INTEGER,
    log_path TEXT,
    created_at TEXT NOT NULL,
    admitted_at TEXT,
    started_at TEXT,
    finished_at TEXT,
    exit_code INTEGER,
    error TEXT,
    deployment_instance TEXT REFERENCES deployment(instance) ON DELETE SET NULL,
    detach INTEGER NOT NULL DEFAULT 0,
    slot_released_at TEXT,
    provider_held_at REAL,
    held_reason TEXT,
    held_details TEXT,
    end_reason TEXT,
    claim_daemon TEXT,
    claim_parameters TEXT,
    claim_tombstone INTEGER NOT NULL DEFAULT 0,
    boot_id TEXT,
    demand_json TEXT,
    demand_source TEXT CHECK (demand_source IN ('explicit', 'learned', 'default')),
    priority TEXT CHECK (priority IN ('foreground', 'background')),
    demand_note TEXT,
    demand_app TEXT,
    demand_kind TEXT,
    demand_target TEXT
);
CREATE INDEX job_state_class_idx ON job(state, class, created_at);
CREATE INDEX job_slot_holding_idx ON job(state, class, slot_released_at, created_at);
CREATE INDEX job_queue_end ON job(
    CASE WHEN COALESCE(started_at, finished_at) GLOB '[0-9][0-9][0-9][0-9]-*'
         THEN julianday(COALESCE(started_at, finished_at)) END)
    WHERE COALESCE(started_at, finished_at) IS NOT NULL;
CREATE INDEX job_pending_queue ON job(
    CASE WHEN created_at GLOB '[0-9][0-9][0-9][0-9]-*'
         THEN julianday(created_at) END)
    WHERE started_at IS NULL AND finished_at IS NULL;

CREATE TABLE job_usage (
    job_id TEXT PRIMARY KEY,
    updated_at TEXT NOT NULL,
    finalized INTEGER NOT NULL DEFAULT 0 CHECK (finalized IN (0, 1)),
    usage TEXT NOT NULL,
    oom_killed INTEGER CHECK (oom_killed IN (0, 1)),
    job_class TEXT,
    app TEXT,
    work_kind TEXT,
    recipe_or_target TEXT,
    peak_memory_bytes INTEGER CHECK (peak_memory_bytes IS NULL OR peak_memory_bytes >= 0),
    peak_cpu_cores REAL CHECK (peak_cpu_cores IS NULL OR peak_cpu_cores >= 0),
    finalized_at TEXT,
    usage_kind TEXT
);
CREATE INDEX job_usage_pending ON job_usage(finalized, job_id);
CREATE INDEX idx_job_usage_demand_specific
    ON job_usage(app, job_class, work_kind, recipe_or_target, finalized_at DESC)
    WHERE finalized_at IS NOT NULL AND usage_kind = 'workload';
CREATE INDEX idx_job_usage_demand_kind
    ON job_usage(app, job_class, work_kind, finalized_at DESC)
    WHERE finalized_at IS NOT NULL AND usage_kind = 'workload';
CREATE INDEX idx_job_usage_demand_class
    ON job_usage(job_class, finalized_at DESC)
    WHERE finalized_at IS NOT NULL AND usage_kind = 'workload';

CREATE TABLE lifecycle_operation (
    id TEXT PRIMARY KEY,
    action TEXT NOT NULL,
    scope TEXT NOT NULL,
    instance TEXT REFERENCES deployment(instance) ON DELETE SET NULL,
    relief INTEGER NOT NULL DEFAULT 0 CHECK (relief IN (0, 1)),
    payload TEXT NOT NULL,
    state TEXT NOT NULL CHECK (state IN ('pending', 'running', 'succeeded', 'failed')),
    unit_name TEXT NOT NULL UNIQUE,
    log_path TEXT NOT NULL,
    created_at TEXT NOT NULL,
    started_at TEXT,
    finished_at TEXT,
    result TEXT,
    error TEXT
);
CREATE UNIQUE INDEX lifecycle_active_scope ON lifecycle_operation(scope)
    WHERE state IN ('pending', 'running');
CREATE UNIQUE INDEX lifecycle_active_relief ON lifecycle_operation(relief)
    WHERE relief=1 AND state IN ('pending', 'running');

CREATE TABLE event (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    ts TEXT NOT NULL,
    kind TEXT NOT NULL,
    subject TEXT NOT NULL,
    message TEXT NOT NULL
);
CREATE INDEX event_ts_idx ON event(ts DESC);
CREATE INDEX event_subject_kind_idx ON event(subject, kind, id DESC);
CREATE INDEX event_degraded_time ON event(
    CASE WHEN ts GLOB '[0-9][0-9][0-9][0-9]-*'
         THEN julianday(ts) END)
    WHERE kind='deployment.degraded';

CREATE TABLE event_dedup (
    subject TEXT NOT NULL,
    kind TEXT NOT NULL,
    scope TEXT NOT NULL,
    comparison_key TEXT NOT NULL,
    event_id INTEGER NOT NULL REFERENCES event(id) ON DELETE CASCADE,
    PRIMARY KEY (subject, kind, scope)
);

CREATE TABLE daemon_identity (
    id INTEGER PRIMARY KEY CHECK (id=1),
    daemon_id TEXT NOT NULL,
    fixture_backfill_done INTEGER NOT NULL DEFAULT 0
);

CREATE TABLE daemon_lease (
    daemon_id TEXT PRIMARY KEY,
    incarnation TEXT NOT NULL,
    pid INTEGER NOT NULL,
    process_start TEXT NOT NULL,
    boot_id TEXT NOT NULL,
    state_dir TEXT NOT NULL,
    renewed_at TEXT NOT NULL,
    expires_at TEXT NOT NULL,
    protected TEXT,
    pinned TEXT,
    taken_over_at TEXT,
    refused_at TEXT,
    refused_pid INTEGER,
    refused_process_start TEXT,
    refused_boot_id TEXT
);

CREATE TABLE daemon_lease_identity (
    id INTEGER PRIMARY KEY CHECK (id=1),
    incarnation TEXT NOT NULL
);

CREATE TABLE daemon_lease_receiver (
    id INTEGER PRIMARY KEY CHECK (id=1),
    started_at TEXT NOT NULL,
    pid INTEGER NOT NULL,
    process_start TEXT NOT NULL
);

CREATE TABLE daemon_lease_takeover (
    daemon_id TEXT NOT NULL,
    incarnation TEXT NOT NULL,
    taken_over_at TEXT NOT NULL,
    refused_at TEXT,
    refused_pid INTEGER,
    refused_process_start TEXT,
    refused_boot_id TEXT,
    PRIMARY KEY (daemon_id, incarnation)
);

CREATE TABLE shared_daemon_lease (
    id INTEGER PRIMARY KEY CHECK (id=1),
    shared_url TEXT NOT NULL,
    accepted INTEGER NOT NULL CHECK (accepted IN (0, 1)),
    reason TEXT
);

CREATE TABLE shared_claim (
    local_job_id TEXT NOT NULL,
    generation INTEGER NOT NULL,
    identity TEXT NOT NULL UNIQUE,
    daemon_id TEXT NOT NULL,
    parameters TEXT NOT NULL,
    protocol TEXT,
    release_requested INTEGER NOT NULL DEFAULT 0,
    released INTEGER NOT NULL DEFAULT 0,
    restart INTEGER NOT NULL DEFAULT 0,
    failed_at REAL,
    response TEXT,
    error TEXT,
    PRIMARY KEY (local_job_id, generation)
);

CREATE TABLE shared_claim_observed (
    daemon_id TEXT NOT NULL,
    claim_identity TEXT NOT NULL,
    mem_current_bytes INTEGER NOT NULL CHECK (mem_current_bytes >= 0),
    observed_at TEXT NOT NULL,
    updated_at TEXT NOT NULL,
    PRIMARY KEY (daemon_id, claim_identity)
);
CREATE INDEX shared_claim_observed_claim ON shared_claim_observed(claim_identity);

CREATE TABLE port_authority (
    id INTEGER PRIMARY KEY CHECK (id=1),
    url TEXT
);

CREATE TABLE port_reservation (
    id TEXT PRIMARY KEY,
    daemon_id TEXT NOT NULL,
    deployment_uid TEXT NOT NULL,
    instance TEXT NOT NULL,
    state TEXT NOT NULL CHECK (state IN ('reserved', 'released', 'moved')),
    moved_to TEXT REFERENCES port_reservation(id)
);

CREATE TABLE port_claim (
    id TEXT PRIMARY KEY,
    reservation_id TEXT NOT NULL REFERENCES port_reservation(id),
    parameters TEXT NOT NULL,
    error TEXT
);

CREATE TABLE port_request (
    id TEXT PRIMARY KEY,
    daemon_id TEXT NOT NULL,
    deployment_uid TEXT NOT NULL,
    instance TEXT NOT NULL,
    parameters TEXT NOT NULL,
    protocol TEXT CHECK (protocol IN ('identity', 'legacy')),
    release_requested INTEGER NOT NULL DEFAULT 0,
    released INTEGER NOT NULL DEFAULT 0,
    response TEXT,
    confirmed_parameters TEXT,
    confirmed_response TEXT,
    generation INTEGER NOT NULL DEFAULT 0,
    error TEXT,
    failed_at REAL
);

CREATE TABLE reserved_port (
    port INTEGER PRIMARY KEY CHECK (port BETWEEN 1 AND 65535),
    reservation_id TEXT NOT NULL REFERENCES port_reservation(id),
    name TEXT NOT NULL,
    UNIQUE (reservation_id, name)
);

CREATE TABLE resource_sample (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    ts TEXT NOT NULL,
    subject TEXT NOT NULL,
    message TEXT NOT NULL
);
CREATE INDEX resource_sample_time ON resource_sample(ts, id);

CREATE TABLE decision_input (
    id TEXT PRIMARY KEY,
    ts TEXT NOT NULL,
    message TEXT NOT NULL
);

CREATE TABLE decision_record (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    ts TEXT NOT NULL,
    kind TEXT NOT NULL,
    input_id TEXT NOT NULL REFERENCES decision_input(id),
    context TEXT NOT NULL DEFAULT '{}',
    outcome TEXT NOT NULL
);
CREATE INDEX decision_record_time ON decision_record(ts, id);
CREATE INDEX decision_record_input ON decision_record(input_id);

CREATE TABLE decision_recording_state (
    id INTEGER PRIMARY KEY CHECK (id=1),
    started_at TEXT NOT NULL,
    started_event_id INTEGER NOT NULL DEFAULT 0,
    capped_through TEXT,
    capped_count INTEGER NOT NULL DEFAULT 0
);
INSERT INTO decision_recording_state(id, started_at, started_event_id)
    VALUES (1, strftime('%Y-%m-%dT%H:%M:%SZ', 'now'), 0);

CREATE TABLE attempt (
    id TEXT PRIMARY KEY,
    kind TEXT NOT NULL,
    owner TEXT NOT NULL,
    target TEXT NOT NULL,
    requested_revision TEXT,
    target_revision TEXT,
    recipe TEXT,
    requested_fixture TEXT,
    build_mode TEXT,
    dry_run INTEGER NOT NULL DEFAULT 0,
    received_at TEXT NOT NULL,
    responded_at TEXT,
    finished_at TEXT,
    outcome TEXT,
    path TEXT,
    instance TEXT,
    deployment_uid TEXT,
    fixture_id TEXT,
    fixture_identity TEXT,
    fixture_inputs TEXT,
    lease_id TEXT,
    operation_id TEXT,
    deploy_unit_name TEXT,
    result_state TEXT,
    subject_id TEXT,
    fixture_drift_summary TEXT,
    target_identity TEXT,
    target_migrations_tree TEXT,
    configuration_fingerprint TEXT,
    fixture_verification TEXT,
    reason_code TEXT,
    reason TEXT,
    next_command TEXT,
    exit_code INTEGER,
    adapter_seconds REAL NOT NULL DEFAULT 0,
    adapter_started_at TEXT,
    timing_complete INTEGER NOT NULL DEFAULT 1,
    queue_seconds REAL NOT NULL DEFAULT 0,
    run_seconds REAL NOT NULL DEFAULT 0,
    cobox_seconds REAL NOT NULL DEFAULT 0,
    application_seconds REAL NOT NULL DEFAULT 0,
    elapsed_seconds REAL NOT NULL DEFAULT 0,
    recorder_pid INTEGER NOT NULL,
    recorder_start TEXT NOT NULL,
    recorder_boot TEXT NOT NULL,
    reason_fallback INTEGER,
    next_command_fallback INTEGER,
    reason_code_source TEXT,
    reuse_candidates TEXT,
    reuse_complete INTEGER,
    reuse_finished_at TEXT,
    reuse_cobox_seconds REAL,
    reuse_queue_seconds REAL,
    reuse_adapter_seconds REAL,
    rebuild_job_id TEXT,
    first_ready_at TEXT,
    ready_cobox_seconds REAL,
    ready_queue_seconds REAL,
    ready_adapter_seconds REAL,
    failure_start TEXT,
    healthy_after_failure_at TEXT,
    false_failure_verdict TEXT
        CHECK (false_failure_verdict IN ('real_outcome', 'false_failure', 'unknown')),
    false_failure_subtype TEXT,
    false_failure_evidence TEXT
);
CREATE INDEX attempt_target ON attempt(owner, target, received_at)
    WHERE kind='deploy' AND dry_run=0;
CREATE INDEX attempt_unfinished ON attempt(received_at) WHERE finished_at IS NULL;
CREATE INDEX attempt_received_time ON attempt(
    CASE WHEN received_at GLOB '[0-9][0-9][0-9][0-9]-*'
         THEN julianday(received_at) END);
CREATE INDEX attempt_finished_time ON attempt(
    CASE WHEN finished_at GLOB '[0-9][0-9][0-9][0-9]-*'
         THEN julianday(finished_at) END);
CREATE INDEX attempt_deploy_context ON attempt(owner, target,
    CASE WHEN received_at GLOB '[0-9][0-9][0-9][0-9]-*'
         THEN julianday(received_at) END,
    CASE WHEN substr(upper(received_at),-1)='Z' OR substr(received_at,-6)='+00:00'
         THEN 1 ELSE 0 END,
    replace(replace(upper(received_at),'Z','+00:00'),' ','T'), id)
    WHERE kind='deploy' AND dry_run=0;
CREATE INDEX attempt_success_context ON attempt(owner, target,
    CASE WHEN finished_at GLOB '[0-9][0-9][0-9][0-9]-*'
         THEN julianday(finished_at) END,
    CASE WHEN substr(upper(finished_at),-1)='Z' OR substr(finished_at,-6)='+00:00'
         THEN 1 ELSE 0 END,
    replace(replace(upper(finished_at),'Z','+00:00'),' ','T'), id)
    WHERE kind='deploy' AND dry_run=0 AND outcome='succeeded';
CREATE INDEX attempt_owner_time ON attempt(owner,
    CASE WHEN received_at GLOB '[0-9][0-9][0-9][0-9]-*'
         THEN julianday(received_at) END,
    CASE WHEN substr(upper(received_at),-1)='Z' OR substr(received_at,-6)='+00:00'
         THEN 1 ELSE 0 END,
    replace(replace(upper(received_at),'Z','+00:00'),' ','T'), id);
CREATE INDEX attempt_ready_witness ON attempt(instance, deployment_uid);

CREATE TABLE attempt_job (
    attempt_id TEXT NOT NULL,
    job_id TEXT NOT NULL,
    role TEXT NOT NULL,
    PRIMARY KEY (attempt_id, job_id)
);
CREATE INDEX attempt_job_work ON attempt_job(job_id);

CREATE TABLE attempt_step (
    id TEXT PRIMARY KEY,
    attempt_id TEXT NOT NULL,
    parent_id TEXT,
    scope TEXT NOT NULL,
    name TEXT NOT NULL,
    started_at TEXT NOT NULL,
    finished_at TEXT,
    elapsed_seconds REAL,
    outcome TEXT,
    error_type TEXT,
    count INTEGER NOT NULL DEFAULT 1
);
CREATE INDEX attempt_step_attempt ON attempt_step(attempt_id, started_at, id);

CREATE TABLE attempt_detail (
    attempt_id TEXT PRIMARY KEY,
    expired_at TEXT,
    dropped_steps INTEGER NOT NULL DEFAULT 0,
    checkout TEXT,
    argv TEXT,
    kubeconfig TEXT,
    instance TEXT,
    diagnose_timeout REAL,
    diagnose_max_bytes INTEGER,
    diagnose_status TEXT,
    diagnose_started_at TEXT,
    diagnose_finished_at TEXT,
    diagnose_exit_code INTEGER,
    diagnose_truncated INTEGER NOT NULL DEFAULT 0,
    recorder_pid INTEGER,
    recorder_start TEXT,
    recorder_boot TEXT,
    deployment_uid TEXT,
    revision TEXT
);

CREATE TABLE attempt_diagnose (
    attempt_id TEXT PRIMARY KEY,
    answer BLOB NOT NULL
);

CREATE TABLE attempt_detail_epoch (installed_at TEXT NOT NULL);
INSERT INTO attempt_detail_epoch VALUES (strftime('%Y-%m-%dT%H:%M:%fZ', 'now'));

CREATE TABLE attempt_recording_epoch (installed_at TEXT NOT NULL);
INSERT INTO attempt_recording_epoch VALUES (strftime('%Y-%m-%dT%H:%M:%fZ', 'now'));

CREATE TABLE guardrail_incident (
    id TEXT PRIMARY KEY,
    guardrail TEXT NOT NULL CHECK (guardrail IN ('protected_data', 'cross_owner_harm')),
    occurred_at TEXT NOT NULL,
    attempt_id TEXT,
    cause TEXT
);
CREATE INDEX guardrail_incident_time ON guardrail_incident(
    CASE WHEN occurred_at GLOB '[0-9][0-9][0-9][0-9]-*'
         THEN julianday(occurred_at) END);

CREATE TABLE guardrail_incident_attribution (
    incident_id TEXT PRIMARY KEY,
    caused_by TEXT NOT NULL CHECK (
        caused_by IN ('cobox', 'cobox_contributed', 'workload', 'caller', 'external', 'unresolved')
    ),
    affected_owner TEXT,
    actor_owner TEXT,
    owner_source TEXT CHECK (
        owner_source IN ('lease', 'job_claim', 'data_ownership', 'daemon', 'ownership_stamp')
    ),
    dataset TEXT
);

CREATE TABLE harm_disruption (
    id TEXT PRIMARY KEY,
    occurred_at TEXT NOT NULL,
    caused_by TEXT NOT NULL CHECK (
        caused_by IN ('workload', 'caller', 'external', 'unresolved')
    ),
    affected_owner TEXT,
    actor_owner TEXT,
    owner_source TEXT CHECK (
        owner_source IN ('lease', 'job_claim', 'data_ownership', 'daemon', 'ownership_stamp')
    ),
    attempt_id TEXT,
    cause TEXT
);
CREATE INDEX harm_disruption_time ON harm_disruption(
    CASE WHEN occurred_at GLOB '[0-9][0-9][0-9][0-9]-*'
         THEN julianday(occurred_at) END);

CREATE TABLE scoring_coverage (
    part TEXT PRIMARY KEY CHECK (
        part IN (
            'queued_or_held',
            'failed_attempts',
            'forced_rebuilds',
            'readiness_delay',
            'protected_data',
            'cross_owner_harm',
            'false_failures',
            'unactionable_failures'
        )
    ),
    started_at TEXT,
    verified INTEGER NOT NULL DEFAULT 1 CHECK (verified IN (0, 1)),
    notes TEXT
);

CREATE VIEW request_attempt AS
WITH ordered AS (
    SELECT id, owner, target, received_at, finished_at, outcome,
           LAG(received_at) OVER w AS previous_at
    FROM attempt WHERE kind = 'deploy' AND dry_run = 0
    WINDOW w AS (PARTITION BY owner, target ORDER BY received_at, id)
), boundaries AS (
    SELECT *, CASE WHEN previous_at IS NULL OR EXISTS (
        SELECT 1 FROM attempt success
        WHERE success.kind='deploy' AND success.dry_run=0
          AND success.owner=ordered.owner AND success.target=ordered.target
          AND success.outcome='succeeded'
          AND julianday(success.finished_at) <= julianday(ordered.received_at)
          AND julianday(success.finished_at) > julianday(ordered.previous_at))
        OR julianday(received_at) >= julianday(previous_at, '+1 hour')
        THEN 1 ELSE 0 END AS starts_request
    FROM ordered
), numbered AS (
    SELECT *, SUM(starts_request) OVER (
        PARTITION BY owner, target ORDER BY received_at, id) AS request_number
    FROM boundaries
)
SELECT id AS attempt_id,
       FIRST_VALUE(id) OVER (
           PARTITION BY owner, target, request_number ORDER BY received_at, id) AS request_id
FROM numbered;

CREATE VIEW request AS
SELECT r.request_id AS id, a.owner, a.target, MIN(a.received_at) AS started_at,
       CASE WHEN SUM(a.outcome = 'succeeded') > 0
            THEN MIN(CASE WHEN a.outcome='succeeded' THEN a.finished_at END)
            WHEN SUM(a.finished_at IS NULL) > 0 THEN NULL
            WHEN julianday('now') < julianday(MAX(a.received_at), '+1 hour') THEN NULL
            ELSE MAX(MAX(a.finished_at),
                strftime('%Y-%m-%dT%H:%M:%fZ', MAX(a.received_at), '+1 hour')) END AS closed_at,
       CASE WHEN SUM(a.outcome = 'succeeded') > 0 THEN 'succeeded'
            WHEN SUM(a.finished_at IS NULL) > 0 THEN 'pending'
            WHEN julianday('now') >= julianday(MAX(a.received_at), '+1 hour')
            THEN 'closed' ELSE 'pending' END AS outcome,
       COUNT(*) AS attempts
FROM request_attempt r JOIN attempt a ON a.id = r.attempt_id GROUP BY r.request_id;

CREATE TRIGGER deployment_clear_event_dedup_on_insert AFTER INSERT ON deployment BEGIN
    DELETE FROM event_dedup WHERE subject=NEW.instance;
END;

CREATE TRIGGER deployment_clear_event_dedup_on_gone AFTER UPDATE OF state ON deployment
WHEN NEW.state='gone' OR (OLD.state='gone' AND NEW.state!='gone') BEGIN
    DELETE FROM event_dedup WHERE subject=NEW.instance;
END;

CREATE TRIGGER deployment_clear_event_dedup_on_delete AFTER DELETE ON deployment BEGIN
    DELETE FROM event_dedup WHERE subject=OLD.instance;
END;

CREATE TRIGGER deployment_clear_readiness_on_gone AFTER UPDATE OF state ON deployment
WHEN NEW.state='gone' OR OLD.state='gone' BEGIN
    UPDATE deployment SET readiness_failure=NULL,waiting=NULL,readiness_reason=NULL
    WHERE instance=NEW.instance;
END;

CREATE TRIGGER deployment_degrade_clock AFTER UPDATE OF state ON deployment
WHEN NEW.state='degraded' AND OLD.state!='degraded'
BEGIN
    UPDATE deployment SET degraded_at=strftime('%Y-%m-%dT%H:%M:%SZ','now') WHERE id=NEW.id;
END;

CREATE TRIGGER deployment_clear_supervisor_observation AFTER UPDATE OF unit_name ON deployment
WHEN NEW.unit_name IS NOT OLD.unit_name
BEGIN
    UPDATE deployment SET supervisor_state=NULL,supervisor_reason=NULL,
        supervisor_checked_at=NULL WHERE id=NEW.id;
END;

CREATE TRIGGER port_release_on_gone AFTER UPDATE OF state,uid ON deployment
WHEN NEW.state='gone' OR NEW.uid IS NOT OLD.uid
BEGIN
    UPDATE port_request SET release_requested=1
    WHERE instance=OLD.instance AND (NEW.state='gone' OR deployment_uid IS NOT NEW.uid);
END;

CREATE TRIGGER port_release_on_delete BEFORE DELETE ON deployment
BEGIN
    UPDATE port_request SET release_requested=1 WHERE instance=OLD.instance;
END;

CREATE TRIGGER shared_claim_job_ended AFTER UPDATE OF state, slot_released_at ON job
WHEN NEW.state IN ('succeeded','failed','cancelled') OR NEW.slot_released_at IS NOT NULL
BEGIN
    UPDATE shared_claim SET release_requested=1
    WHERE local_job_id=NEW.id AND released=0;
END;

CREATE TRIGGER shared_claim_job_removed BEFORE DELETE ON job
BEGIN
    UPDATE shared_claim SET release_requested=1
    WHERE local_job_id=OLD.id AND released=0;
END;
