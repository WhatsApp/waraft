%%% Copyright (c) Meta Platforms, Inc. and affiliates. All rights reserved.
%%%
%%% This source code is licensed under the Apache 2.0 license found in
%%% the LICENSE file in the root directory of this source tree.
%%%
%%% This file defines general macros and data structures shared across modules.

%% The name of the RAFT application.
-define(RAFT_APPLICATION, wa_raft).

%%-------------------------------------------------------------------
%% Registered information about applications and partitions
%%-------------------------------------------------------------------

%% Name of the application environment key that is expected to contain a path
%% to the directory in which RAFT should place the partition paths for the
%% RAFT partitions under a RAFT client application. This environment value uses
%% the application search order to determine the value to use.
-define(RAFT_DATABASE, raft_database).
%% Default location containing databases for RAFT partitions part of a RAFT client application
-define(RAFT_DATABASE_PATH(Application), (wa_raft_env:database_path(Application))).
%% Registered database location for the specified RAFT partition
-define(RAFT_PARTITION_PATH(Table, Partition), (wa_raft_part_sup:registered_partition_path(Table, Partition))).

%% Registered name of the RAFT partition supervisor for a RAFT partition
-define(RAFT_SUPERVISOR_NAME(Table, Partition), (wa_raft_part_sup:registered_name(Table, Partition))).
%% Registered name of the RAFT acceptor server for a RAFT partition
-define(RAFT_ACCEPTOR_NAME(Table, Partition), (wa_raft_acceptor:registered_name(Table, Partition))).
%% Registered name of the RAFT log server for a RAFT partition
-define(RAFT_LOG_NAME(Table, Partition), (wa_raft_log:registered_name(Table, Partition))).
%% Registered name of the RAFT server for a RAFT partition
-define(RAFT_SERVER_NAME(Table, Partition), (wa_raft_server:registered_name(Table, Partition))).
%% Registered name of the RAFT storage server for a RAFT partition
-define(RAFT_STORAGE_NAME(Table, Partition), (wa_raft_storage:registered_name(Table, Partition))).

%% Default distribution provider module
-define(RAFT_DEFAULT_DISTRIBUTION_MODULE, wa_raft_distribution).
%% Default log provider module
-define(RAFT_DEFAULT_LOG_MODULE, wa_raft_log_ets).
%% Default storage provider module
-define(RAFT_DEFAULT_STORAGE_MODULE, wa_raft_storage_ets).
%% Default module for handling outgoing transports
-define(RAFT_DEFAULT_TRANSPORT_MODULE, wa_raft_dist_transport).
%% Default module for log labeling
-define(RAFT_DEFAULT_LABEL_MODULE, undefined).

%% RAFT election max weight
-define(RAFT_ELECTION_MAX_WEIGHT, 10).
%% Raft election default weight
-define(RAFT_ELECTION_DEFAULT_WEIGHT, ?RAFT_ELECTION_MAX_WEIGHT).

%% Name of server state persist file
-define(STATE_FILE_NAME, "state").
%% Name prefix for snapshots
-define(SNAPSHOT_PREFIX, "snapshot").
%% Snapshot name
-define(SNAPSHOT_NAME(Index, Term), (?SNAPSHOT_PREFIX "." ++ integer_to_list(Index) ++ "." ++ integer_to_list(Term))).

%% Witness Snapshot name
-define(WITNESS_SNAPSHOT_NAME(Index, Term), (?SNAPSHOT_PREFIX "." ++ integer_to_list(Index) ++ "." ++ integer_to_list(Term) ++ ".witness")).

%% Location of a snapshot
-define(RAFT_SNAPSHOT_PATH(Path, Name), (filename:join(Path, Name))).
-define(RAFT_SNAPSHOT_PATH(Table, Partition, Name), ?RAFT_SNAPSHOT_PATH(?RAFT_PARTITION_PATH(Table, Partition), Name)).
-define(RAFT_SNAPSHOT_PATH(Table, Partition, Index, Term), ?RAFT_SNAPSHOT_PATH(Table, Partition, ?SNAPSHOT_NAME(Index, Term))).

%% [Transport] Atomics - field index for update timestamp
-define(RAFT_TRANSPORT_ATOMICS_UPDATED_TS, 1).
%% [Transport] Transport atomics - field count
-define(RAFT_TRANSPORT_TRANSPORT_ATOMICS_COUNT, 1).
%% [Transport] File atomics - field count
-define(RAFT_TRANSPORT_FILE_ATOMICS_COUNT, 1).

-define(READ_OP, '$read').

%%-------------------------------------------------------------------
%% Metrics
%%-------------------------------------------------------------------

-define(RAFT_METRICS_MODULE_KEY, {?RAFT_APPLICATION, raft_metrics_module}).
-define(RAFT_METRICS_MODULE, (persistent_term:get(?RAFT_METRICS_MODULE_KEY, wa_raft_metrics))).
-define(RAFT_COUNT(Table, Metric), ?RAFT_METRICS_MODULE:count({raft, Table, Metric})).
-define(RAFT_COUNTV(Table, Metric, Value), ?RAFT_METRICS_MODULE:countv({raft, Table, Metric}, Value)).
-define(RAFT_GATHER(Table, Metric, Value), ?RAFT_METRICS_MODULE:gather({raft, Table, Metric}, Value)).
-define(RAFT_GATHER_LATENCY(Table, Metric, Value), ?RAFT_METRICS_MODULE:gather_latency({raft, Table, Metric}, Value)).

%%-------------------------------------------------------------------
%% Global Configuration
%%-------------------------------------------------------------------

%% Get global config
-define(RAFT_CONFIG(Name), (application:get_env(?RAFT_APPLICATION, Name))).
-define(RAFT_CONFIG(Name, Default), (application:get_env(?RAFT_APPLICATION, Name, Default))).

%% Default metrics module
-define(RAFT_METRICS_MODULE(), ?RAFT_CONFIG(raft_metrics_module)).

%% Default Call timeout for all cross node gen_server:call
-define(RAFT_RPC_CALL_TIMEOUT(), ?RAFT_CONFIG(raft_rpc_call_timeout, 10000)).
%% Default call timeout for storage related operation (we need bigger default since storage can be slower)
-define(RAFT_STORAGE_CALL_TIMEOUT(), ?RAFT_CONFIG(raft_storage_call_timeout, 60000)).

%% Maximum number of concurrent outgoing snapshot transfers initiated by leaders.
-define(RAFT_MAX_CONCURRENT_SNAPSHOT_CATCHUP(), ?RAFT_CONFIG(raft_max_snapshot_catchup, 5)).
%% Maximum number of concurrent incoming snapshot transfers.
-define(RAFT_MAX_CONCURRENT_INCOMING_SNAPSHOT_TRANSFERS(), ?RAFT_CONFIG(raft_max_incoming_snapshot_transfers, 5)).
%% Maximum number of concurrent incoming snapshot transfers of witness snapshots.
-define(RAFT_MAX_CONCURRENT_INCOMING_WITNESS_SNAPSHOT_TRANSFERS(), ?RAFT_CONFIG(raft_max_incoming_witness_snapshot_transfers, 10)).

%% Time in seconds after which a transport that has not made progress should be considered failed
-define(RAFT_TRANSPORT_IDLE_TIMEOUT(), ?RAFT_CONFIG(transport_idle_timeout_secs, 30)).

%% Maximum number of previous inactive transports to retain info for.
-define(RAFT_TRANSPORT_INACTIVE_INFO_LIMIT(), ?RAFT_CONFIG(raft_transport_inactive_info_limit, 30)).

%% Size in bytes of individual chunks (messages containing file data) to be sent during transports
%% using the dist transport provider
-define(RAFT_DIST_TRANSPORT_CHUNK_SIZE(), ?RAFT_CONFIG(dist_transport_chunk_size, 1 * 1024 * 1024)).
%% Maximum number of chunks that can be sent by the dist transport provider without being
%% acknowledged by the recipient
-define(RAFT_DIST_TRANSPORT_MAX_INFLIGHT(), ?RAFT_CONFIG(dist_transport_max_inflight, 4)).

%%-------------------------------------------------------------------
%% Configuration
%%-------------------------------------------------------------------

%% Get application-scoped config
-define(RAFT_APP_CONFIG(App, Name, Default), (wa_raft_env:get_env(App, Name, Default))).

%% Get table-scoped config (supports {table_overrides, #{Table => Value}, AppDefault})
-define(RAFT_TABLE_CONFIG(App, Table, Name, Default), (wa_raft_env:get_table_env(App, Table, Name, Default))).

%%-------------------------------------------------------------------
%% Application-scoped Configuration
%%-------------------------------------------------------------------

%% Whether or not this node is eligible to be leader.
-define(RAFT_LEADER_ELIGIBLE, raft_leader_eligible).
-define(RAFT_LEADER_ELIGIBLE(App), (?RAFT_APP_CONFIG(App, ?RAFT_LEADER_ELIGIBLE, true) =/= false)).
%% Relative "weight" at which this node will trigger elections and thereby be elected.
-define(RAFT_ELECTION_WEIGHT, raft_election_weight).
-define(RAFT_ELECTION_WEIGHT(App), wa_raft_env:election_weight(App)).

%% Time in seconds to retain transport destination directories after use
-define(RAFT_TRANSPORT_RETAIN_INTERVAL, transport_retain_min_secs).
-define(RAFT_TRANSPORT_RETAIN_INTERVAL(App), ?RAFT_APP_CONFIG(App, ?RAFT_TRANSPORT_RETAIN_INTERVAL, 300)).

%%-------------------------------------------------------------------
%% Table-scoped Configuration
%%-------------------------------------------------------------------

%% Maximum number of pending applies for any single RAFT partition
-define(RAFT_MAX_PENDING_APPLIES, raft_max_pending_applies).
-define(RAFT_MAX_PENDING_APPLIES(App, Table), ?RAFT_TABLE_CONFIG(App, Table, {?RAFT_MAX_PENDING_APPLIES, raft_apply_queue_max_size}, 1000)).
%% Maximum bytes of pending applies for any single RAFT partition
-define(RAFT_MAX_PENDING_APPLY_BYTES, raft_max_pending_apply_bytes).
-define(RAFT_MAX_PENDING_APPLY_BYTES(App, Table), ?RAFT_TABLE_CONFIG(App, Table, ?RAFT_MAX_PENDING_APPLY_BYTES, 32_000_000)).
%% Maximum number of pending high priority commits for any single RAFT partition
-define(RAFT_MAX_PENDING_HIGH_PRIORITY_COMMITS, raft_max_pending_high_priority_commits).
-define(RAFT_MAX_PENDING_HIGH_PRIORITY_COMMITS(App, Table), ?RAFT_TABLE_CONFIG(App, Table, ?RAFT_MAX_PENDING_HIGH_PRIORITY_COMMITS, 1500)).
%% Maximum number of pending low priority commits for any single RAFT partition
-define(RAFT_MAX_PENDING_LOW_PRIORITY_COMMITS, raft_max_pending_low_priority_commits).
-define(RAFT_MAX_PENDING_LOW_PRIORITY_COMMITS(App, Table), ?RAFT_TABLE_CONFIG(App, Table, ?RAFT_MAX_PENDING_LOW_PRIORITY_COMMITS, 250)).
%% Maximum number of pending reads for any single RAFT partition
-define(RAFT_MAX_PENDING_READS, raft_max_pending_reads).
-define(RAFT_MAX_PENDING_READS(App, Table), ?RAFT_TABLE_CONFIG(App, Table, ?RAFT_MAX_PENDING_READS, 5000)).

%% Whether or not to enable RAFT pre-vote for spurious election control.
-define(RAFT_ELECTION_PRE_VOTE, raft_election_pre_vote).
-define(RAFT_ELECTION_PRE_VOTE(App, Table), (?RAFT_TABLE_CONFIG(App, Table, ?RAFT_ELECTION_PRE_VOTE, true) =:= true)).

%% Whether or not the leader should step down if it has not received heartbeat
%% responses from a quorum of followers within the liveness grace period.
-define(RAFT_LEADER_CHECK_QUORUM, raft_leader_check_quorum).
-define(RAFT_LEADER_CHECK_QUORUM(App, Table), (?RAFT_TABLE_CONFIG(App, Table, ?RAFT_LEADER_CHECK_QUORUM, false) =/= false)).

%% Maximum time in milliseconds since the last quorum-acknowledged heartbeat
%% during which the leader may serve strong reads directly from local storage
%% without initiating a fresh log entry to re-establish leadership. Setting
%% this to `0` (the default) disables the lease and forces every strong read
%% to go through the full quorum-establishment path. When enabled, the value
%% must be safely below the election timeout minus expected clock skew and
%% one-way network latency.
-define(RAFT_LEADER_READ_LEASE_MS, raft_leader_read_lease_ms).
-define(RAFT_LEADER_READ_LEASE_MS(App, Table), ?RAFT_TABLE_CONFIG(App, Table, ?RAFT_LEADER_READ_LEASE_MS, 0)).

%% Time in milliseconds during which a leader was unable to replicate heartbeats to a
%% quorum of followers before considering the leader to be stale.
-define(RAFT_LEADER_STALE_INTERVAL, raft_max_heartbeat_age_msecs).
-define(RAFT_LEADER_STALE_INTERVAL(App, Table), ?RAFT_TABLE_CONFIG(App, Table, ?RAFT_LEADER_STALE_INTERVAL, 180 * 1000)).
%% Interval in milliseconds between heartbeats sent by RAFT leaders with no pending log entries
-define(RAFT_HEARTBEAT_INTERVAL, raft_heartbeat_interval_ms).
-define(RAFT_HEARTBEAT_INTERVAL(App, Table), ?RAFT_TABLE_CONFIG(App, Table, ?RAFT_HEARTBEAT_INTERVAL, 120)).
%% Maximum number of log entries to include in a single heartbeat
-define(RAFT_HEARTBEAT_MAX_ENTRIES, raft_max_log_entries_per_heartbeat).
-define(RAFT_HEARTBEAT_MAX_ENTRIES(App, Table), ?RAFT_TABLE_CONFIG(App, Table, ?RAFT_HEARTBEAT_MAX_ENTRIES, 15)).
%% Maximum bytes of log entries to include in a single heartbeat
-define(RAFT_HEARTBEAT_MAX_BYTES, raft_max_heartbeat_size).
-define(RAFT_HEARTBEAT_MAX_BYTES(App, Table), ?RAFT_TABLE_CONFIG(App, Table, ?RAFT_HEARTBEAT_MAX_BYTES, 1 * 1024 * 1024)).
%% Time in milliseconds to wait to collect pending log entries into a single heartbeat before
%% triggering a heartbeat due to having pending log entries
-define(RAFT_COMMIT_BATCH_INTERVAL, raft_commit_batch_interval_ms).
-define(RAFT_COMMIT_BATCH_INTERVAL(App, Table), ?RAFT_TABLE_CONFIG(App, Table, ?RAFT_COMMIT_BATCH_INTERVAL, 2)).
%% Maximum number of pending log entries to collect before a heartbeat is forced. This should
%% be at most equal to the maximum number of log entries permitted per heartbeat.
-define(RAFT_COMMIT_BATCH_MAX_ENTRIES, raft_commit_batch_max).
-define(RAFT_COMMIT_BATCH_MAX_ENTRIES(App, Table), ?RAFT_TABLE_CONFIG(App, Table, ?RAFT_COMMIT_BATCH_MAX_ENTRIES, 15)).
%% Maximum number of log entries to speculatively retain in the log due to followers
%% not yet reporting having replicated the log entry locally
-define(RAFT_MAX_RETAINED_ENTRIES, raft_max_retained_entries).
-define(RAFT_MAX_RETAINED_ENTRIES(App, Table), ?RAFT_TABLE_CONFIG(App, Table, {?RAFT_MAX_RETAINED_ENTRIES, max_log_rotate_delay}, 1500000)).

%% Maximum number of log entries to queue for application by storage at once before
%% continuing to process the incoming message queue on the RAFT server.
-define(RAFT_MAX_CONSECUTIVE_APPLY_ENTRIES, raft_apply_log_batch_size).
-define(RAFT_MAX_CONSECUTIVE_APPLY_ENTRIES(App, Table), ?RAFT_TABLE_CONFIG(App, Table, ?RAFT_MAX_CONSECUTIVE_APPLY_ENTRIES, 200)).
%% Maximum bytes of log entries to queue for application by storage at once before
%% continuing to process the incoming message queue on the RAFT server.
-define(RAFT_MAX_CONSECUTIVE_APPLY_BYTES, raft_apply_batch_max_bytes).
-define(RAFT_MAX_CONSECUTIVE_APPLY_BYTES(App, Table), ?RAFT_TABLE_CONFIG(App, Table, ?RAFT_MAX_CONSECUTIVE_APPLY_BYTES, 200 * 4 * 1024)).

%% Minimum time in milliseconds since receiving the last valid leader heartbeat
%% before triggering a new election due to term timeout. This time should be much
%% greater than the maximum expected network delay.
-define(RAFT_ELECTION_TIMEOUT_MIN, raft_election_timeout_ms).
-define(RAFT_ELECTION_TIMEOUT_MIN(App, Table), ?RAFT_TABLE_CONFIG(App, Table, ?RAFT_ELECTION_TIMEOUT_MIN, 5000)).
%% Startup protection may be extended, but must not be shorter than the election
%% minimum because pre-restart leader promises are not persisted.
-define(RAFT_STARTUP_GRACE_PERIOD_MS, raft_startup_grace_period_ms).
-define(RAFT_STARTUP_GRACE_PERIOD_MS(App, Table), ?RAFT_TABLE_CONFIG(App, Table, ?RAFT_STARTUP_GRACE_PERIOD_MS, ?RAFT_ELECTION_TIMEOUT_MIN(App, Table))).
%% Maximum time in milliseconds since receiving the last valid leader heartbeat
%% before triggering a new election due to term timeout. The difference between this
%% time and the minimum election timeout should be much greater than the expected
%% variance in network delay.
-define(RAFT_ELECTION_TIMEOUT_MAX, raft_election_timeout_ms_max).
-define(RAFT_ELECTION_TIMEOUT_MAX(App, Table), ?RAFT_TABLE_CONFIG(App, Table, ?RAFT_ELECTION_TIMEOUT_MAX, 7500)).

%% Whether or not a candidate is allowed to buffer incoming commits and reads while
%% waiting on an election result. No limit is placed on the number of requests held
%% by the candidate during the election; however, requests will not be retained
%% between elections.
-define(RAFT_CANDIDATE_BUFFER_REQUESTS, raft_candidate_buffer_requests).
-define(RAFT_CANDIDATE_BUFFER_REQUESTS(App, Table), (?RAFT_TABLE_CONFIG(App, Table, ?RAFT_CANDIDATE_BUFFER_REQUESTS, false) =:= true)).

%% The maximum time in milliseconds during which a leader can continue to be considered live without
%% receiving an updated heartbeat response quorum from replicas or during which a follower or witness
%% can be considered live without receiving a heartbeat from a valid leader of the current term. On a
%% non-leader replica this period additionally gates staleness reporting: it bounds how long the most
%% recent first-hand evidence of the leader's commit index (from an AppendEntries reception or a
%% carried-over prior-tenure quorum) may age before the replica's knowledge of the commit index is
%% considered untrustworthy for read serving via `wa_raft_info:get_stale/2`.
-define(RAFT_LIVENESS_GRACE_PERIOD_MS, raft_liveness_grace_period_ms).
-define(RAFT_LIVENESS_GRACE_PERIOD_MS(App, Table), ?RAFT_TABLE_CONFIG(App, Table, ?RAFT_LIVENESS_GRACE_PERIOD_MS, 30_000)).
%% The maximum number of log entries that may remain unapplied in a follower's or witness's log
%% compared to the leader's commit index before the replica is considered stale.
-define(RAFT_STALE_GRACE_PERIOD_ENTRIES, raft_stale_grace_period_entries).
-define(RAFT_STALE_GRACE_PERIOD_ENTRIES(App, Table), ?RAFT_TABLE_CONFIG(App, Table, ?RAFT_STALE_GRACE_PERIOD_ENTRIES, 5_000)).

%% Minimum amount of time in seconds since the last successfully received
%% heartbeat from a leader of a term for non-forced promotion to be allowed.
-define(RAFT_PROMOTION_GRACE_PERIOD, raft_promotion_grace_period_secs).
-define(RAFT_PROMOTION_GRACE_PERIOD(App, Table), ?RAFT_TABLE_CONFIG(App, Table, ?RAFT_PROMOTION_GRACE_PERIOD, 60)).

%% Maximum number of log entries to include in a Handover RPC to pass
%% leadership to another peer. A limit is enforced to prevent a handover
%% trying to send huge numbers of logs to catchup a peer during handover.
-define(RAFT_HANDOVER_MAX_ENTRIES, raft_max_handover_log_entries).
-define(RAFT_HANDOVER_MAX_ENTRIES(App, Table), ?RAFT_TABLE_CONFIG(App, Table, ?RAFT_HANDOVER_MAX_ENTRIES, 200)).
%% Maximum number of total log entries from the leader's current log that a
%% peer has not yet confirmed to be applied. This limit helps prevent nodes who
%% may have already received all the current log entries but are behind in
%% actually applying them to the underlying storage from becoming leader due to
%% handover before they are ready. This defaults to equal to the maximum number
%% of missing log entries. (See `?RAFT_HANDOVER_MAX_ENTRIES`.)
-define(RAFT_HANDOVER_MAX_UNAPPLIED_ENTRIES, raft_handover_max_unapplied_entries).
-define(RAFT_HANDOVER_MAX_UNAPPLIED_ENTRIES(App, Table), ?RAFT_TABLE_CONFIG(App, Table, ?RAFT_HANDOVER_MAX_UNAPPLIED_ENTRIES, undefined)).
%% Maximum total byte size of log entries to include in a Handover RPC.
-define(RAFT_HANDOVER_MAX_BYTES, raft_max_handover_log_size).
-define(RAFT_HANDOVER_MAX_BYTES(App, Table), ?RAFT_TABLE_CONFIG(App, Table, ?RAFT_HANDOVER_MAX_BYTES, 50 * 1024 * 1024)).
%% Time in milliseconds to wait before considering a previously triggered handover failed.
-define(RAFT_HANDOVER_TIMEOUT, raft_handover_timeout_ms).
-define(RAFT_HANDOVER_TIMEOUT(App, Table), ?RAFT_TABLE_CONFIG(App, Table, ?RAFT_HANDOVER_TIMEOUT, 600)).

%% Minimum number of log entries past the minimum kept by the RAFT server before triggering
%% log rotation
-define(RAFT_LOG_ROTATION_INTERVAL, raft_max_log_records_per_file).
-define(RAFT_LOG_ROTATION_INTERVAL(App, Table), ?RAFT_TABLE_CONFIG(App, Table, ?RAFT_LOG_ROTATION_INTERVAL, 200000)).
%% Maximum number of log entries past the minimum kept by the RAFT server to retain in
%% the log after rotation
-define(RAFT_LOG_ROTATION_KEEP, raft_max_log_records).
-define(RAFT_LOG_ROTATION_KEEP(App, Table, Interval), ?RAFT_TABLE_CONFIG(App, Table, ?RAFT_LOG_ROTATION_KEEP, (Interval) * 10)).
%% Whether log rotation should be controlled by local log length or by
%% leader-announced cluster trimming index
-define(RAFT_LOG_ROTATION_BY_TRIM_INDEX, raft_rotate_by_trim_index).
-define(RAFT_LOG_ROTATION_BY_TRIM_INDEX(App, Table), (?RAFT_TABLE_CONFIG(App, Table, {?RAFT_LOG_ROTATION_BY_TRIM_INDEX, use_trim_index}, false) =:= true)).

%% Whether or not the log should return entries in external term format
%% when log entries are fetched for heartbeats
-define(RAFT_LOG_HEARTBEAT_BINARY_ENTRIES, raft_log_heartbeat_binary_entries).
-define(RAFT_LOG_HEARTBEAT_BINARY_ENTRIES(App, Table),
    (?RAFT_TABLE_CONFIG(App, Table, ?RAFT_LOG_HEARTBEAT_BINARY_ENTRIES, false) =:= true)
).

%% The number of log entries that have yet to be applied on a follower after
%% which leaders should send a storage snapshot in lieu of continuing regular
%% replication using log entries in heartbeats.
-define(RAFT_SNAPSHOT_CATCHUP_THRESHOLD, raft_snapshot_catchup_threshold).
-define(RAFT_SNAPSHOT_CATCHUP_THRESHOLD(App, Table), ?RAFT_TABLE_CONFIG(App, Table, ?RAFT_SNAPSHOT_CATCHUP_THRESHOLD, 100000)).
%% Number of milliseconds to wait before attempting to send a new storage snapshot
%% to a follower that previously rejected a snapshot due to being overloaded.
-define(RAFT_SNAPSHOT_CATCHUP_OVERLOADED_BACKOFF_MS, raft_snapshot_catchup_overloaded_backoff_ms).
-define(RAFT_SNAPSHOT_CATCHUP_OVERLOADED_BACKOFF_MS(App, Table), ?RAFT_TABLE_CONFIG(App, Table, ?RAFT_SNAPSHOT_CATCHUP_OVERLOADED_BACKOFF_MS, 10 * 1000)).
%% Number of milliseconds to wait before attempting to send a new storage snapshot
%% to a follower that previously successfully received a storage snapshot.
-define(RAFT_SNAPSHOT_CATCHUP_COMPLETED_BACKOFF_MS, raft_snapshot_catchup_completed_backoff_ms).
-define(RAFT_SNAPSHOT_CATCHUP_COMPLETED_BACKOFF_MS(App, Table), ?RAFT_TABLE_CONFIG(App, Table, ?RAFT_SNAPSHOT_CATCHUP_COMPLETED_BACKOFF_MS, 20 * 1000)).
%% Number of milliseconds to wait before attempting to send a new storage snapshot
%% to a follower that previously failed to receive a storage snapshot.
-define(RAFT_SNAPSHOT_CATCHUP_FAILED_BACKOFF_MS, raft_snapshot_catchup_failed_backoff_ms).
-define(RAFT_SNAPSHOT_CATCHUP_FAILED_BACKOFF_MS(App, Table), ?RAFT_TABLE_CONFIG(App, Table, ?RAFT_SNAPSHOT_CATCHUP_FAILED_BACKOFF_MS, 10 * 1000)).
%% Whether leaders should ask a follower whether it can accept a snapshot before
%% creating the storage snapshot destined for it. The follower still performs the
%% authoritative check when the transport itself is offered.
-define(RAFT_SNAPSHOT_CATCHUP_PRECHECK, raft_snapshot_catchup_precheck).
-define(RAFT_SNAPSHOT_CATCHUP_PRECHECK(App, Table), ?RAFT_TABLE_CONFIG(App, Table, ?RAFT_SNAPSHOT_CATCHUP_PRECHECK, true) =:= true).
%% Number of milliseconds to wait for a follower to answer the snapshot catchup
%% precheck before falling back to creating the snapshot.
-define(RAFT_SNAPSHOT_CATCHUP_PRECHECK_TIMEOUT_MS, raft_snapshot_catchup_precheck_timeout_ms).
-define(RAFT_SNAPSHOT_CATCHUP_PRECHECK_TIMEOUT_MS(App, Table), ?RAFT_TABLE_CONFIG(App, Table, ?RAFT_SNAPSHOT_CATCHUP_PRECHECK_TIMEOUT_MS, 1000)).

%% Number of omitted log entries to skip actually applying to storage when
%% operating as a witness.
-define(RAFT_STORAGE_WITNESS_APPLY_INTERVAL, raft_storage_witness_apply_interval).
-define(RAFT_STORAGE_WITNESS_APPLY_INTERVAL(App, Table), ?RAFT_TABLE_CONFIG(App, Table, ?RAFT_STORAGE_WITNESS_APPLY_INTERVAL, 5000)).

%% Whether or not the storage server should request more log entries
%% when the apply queue is empty.
-define(RAFT_STORAGE_NOTIFY_COMPLETE, raft_storage_notify_complete).
-define(RAFT_STORAGE_NOTIFY_COMPLETE(App, Table), (?RAFT_TABLE_CONFIG(App, Table, ?RAFT_STORAGE_NOTIFY_COMPLETE, true) =:= true)).

%% The allowed maximum number of applies in the queue when the RAFT
%% server receives a completion notification from the storage server
%% before it will ignore the notification.
-define(RAFT_STORAGE_NOTIFY_COMPLETE_BUFFER, raft_storage_notify_complete_buffer).
-define(RAFT_STORAGE_NOTIFY_COMPLETE_BUFFER(App, Table), ?RAFT_TABLE_CONFIG(App, Table, ?RAFT_STORAGE_NOTIFY_COMPLETE_BUFFER, 100)).

%%-------------------------------------------------------------------
%% Records
%%-------------------------------------------------------------------

%% Log position
-record(raft_log_pos, {
    %% log sequence number
    index = 0 :: wa_raft_log:log_index(),
    %% leader's term when log entry is created
    term = 0 :: wa_raft_log:log_term()
}).

%% Log handle.
-record(raft_log, {
    name :: wa_raft_log:log_name(),
    application :: atom(),
    table :: wa_raft:table(),
    partition :: wa_raft:partition(),
    provider :: module()
}).

%% This record represents the identity of a RAFT replica, usable to
%% distinguish different RAFT replicas from one another. This record
%% is not guaranteed to remain structurally compatible between versions
%% of RAFT and so should not be persisted between runtimes nor sent
%% between RAFT servers. It is generally allowed to inspect the fields
%% of this record, however, similarly, this record is subject to change
%% at any time.
-record(raft_identity, {
    % The service name (registered name) of the RAFT server that this
    % identity record refers to.
    name :: atom(),
    % The node that the RAFT server that this identity record refers
    % to is located on.
    node :: node()
}).

%% This record represents a RAFT instance identifier.
-record(raft_identifier, {
    application :: atom(),
    table :: wa_raft:table(),
    partition :: wa_raft:partition()
}).

%%-------------------------------------------------------------------
%% Records for registered application and partition information
%%-------------------------------------------------------------------

%% Information about an application that has started a RAFT supervisor.
-record(raft_application, {
    % Application name
    name :: atom(),
    % Config search path
    config_search_apps :: [atom()]
}).

%% Normalized options produced by `wa_raft_part_sup` for passing into RAFT processes.
%% Not to be created externally.
-record(raft_options, {
    % General options
    application :: atom(),
    table :: wa_raft:table(),
    partition :: wa_raft:partition(),
    self :: #raft_identity{},
    identifier :: #raft_identifier{},
    database :: file:filename(),

    % Acceptor options
    acceptor_name :: atom(),

    % Distribution options
    distribution_module :: module(),

    % Label options
    label_module :: undefined | module(),

    % Log options
    log_name :: atom(),
    log_module :: module(),

    % Queue options
    queue_name :: atom(),
    queue_counters :: atomics:atomics_ref(),
    queue_reads :: atom(),

    % Server options
    server_name :: atom(),

    % Storage options
    storage_name :: atom(),
    storage_module :: module(),

    % Partition supervisor options
    supervisor_name :: atom(),

    % Transport options
    transport_cleanup_name :: atom(),
    transport_directory :: file:filename(),
    transport_module :: module()
}).

%%-------------------------------------------------------------------
%% Internal server states
%%-------------------------------------------------------------------

%% Raft runtime state
-record(raft_state, {
    %% Owning application
    application :: atom(),
    %% RAFT server name
    name :: atom(),
    %% RAFT server's cluster identity
    self :: #raft_identity{},
    %% RAFT replica's local identifier
    identifier :: #raft_identifier{},
    %% Table name
    table :: wa_raft:table(),
    %% Partition number
    partition :: wa_raft:partition(),
    %% Local path to partition data
    partition_path :: string(),

    %% Current view into this RAFT replica's log state
    log_view :: wa_raft_log:view(),
    %% Current queue handle
    queues :: wa_raft_queue:queues(),

    %% Active module for distribution of RPCs
    distribution_module :: module(),
    %% Active module for labeling of log entries
    label_module :: module() | undefined,

    %% Name of this RAFT replica's storage server
    storage :: atom(),

    %% The index of the latest log entry in the local log that is known to
    %% match the log entries committed by the cluster
    commit_index = 0 :: non_neg_integer(),
    %% The index of the latest log entry that has been sent to storage to be
    %% applied
    last_applied = 0 :: non_neg_integer(),

    %% The most recently written RAFT configuration and the index at which it
    %% was written if a configuration exists in storage
    cached_config :: undefined | {wa_raft_log:log_index(), wa_raft_server:config()},
    %% [Leader] The label of the last log entry in the current log
    last_label :: undefined | term(),
    %% [Leader] The monotonic-clock (milliseconds) quorum timestamp computed
    %% from heartbeat responses — the instant at which a majority of cluster
    %% members had acknowledged this leader's heartbeats. Written only by
    %% `update_quorum_ts/{1,2}` (via `update_heartbeat_reply_ts/2`) and by
    %% leader `enter_state` entry. Read only by leader-context call sites
    %% (`leader_eligible/1`, `try_lease_read/2`, and the leader clause of
    %% `update_status/2`). Not touched on non-leader `enter_state`; a
    %% recently-stepped-down leader's value survives as commit-index freshness
    %% evidence for `update_status/2` and `leader_delay/2`.
    leader_quorum_ts :: undefined | integer(),
    %% The most recently seen commit index from a leader heartbeat
    leader_commit_index :: undefined | non_neg_integer(),
    %% The monotonic-clock (milliseconds) instant at which this replica had
    %% first-hand evidence that its knowledge of the leader's commit index
    %% was current. Written by (a) non-leader receipt of AppendEntries from a
    %% leader (paired with `leader_commit_index`) and (b) leader self-advance
    %% of `commit_index` in `leader_advance_commit_index/1` (the match-index
    %% quorum that produced the new commit index is itself the freshness
    %% evidence). Never advanced by heartbeat *ticks*.
    leader_commit_index_ts :: undefined | integer(),

    %% The largest RAFT term that has been observed in the cluster or reached
    %% by this RAFT replica
    current_term = 0 :: non_neg_integer(),
    %% The peer that this RAFT replica voted for in the current term
    voted_for :: undefined | node(),
    %% The affirmative votes for leadership this RAFT replica has received from
    %% the cluster in the current term
    votes = #{} :: #{node() => boolean()},
    %% The reference identifying the current round of pre-votes.
    pre_vote_ref :: undefined | reference(),
    %% The status of the pre-votes for the current round of pre-votes.
    pre_votes = #{} :: #{node() => boolean()},
    %% The type of the next election
    next_election_type = normal :: wa_raft_server:election_type() | handover,
    %% [Follower] A lease-safe handover must be acknowledged before force votes.
    handover_wait :: undefined | reference(),
    %% The leader of the current RAFT term if known
    leader :: undefined | #raft_identity{},

    %% Quorum freshness timestamps must exceed this boundary. It can be in the
    %% future during startup and advances on ambiguous handover termination.
    quorum_epoch_ts :: undefined | integer(),
    %% The timestamp (milliseconds monotonic clock) that the current state of
    %% this RAFT replica was reached
    state_start_ts :: non_neg_integer(),

    %% [Leader] The list of pending operations in the current commit batch
    %%          that are in queue to be appended and replicated after a short
    %%          wait to see if multiple commits can be handled at once to
    %%          reduce overhead
    pending_high = [] :: [{gen_server:from(), wa_raft_acceptor:op()}],

    pending_low = [] :: [{gen_server:from(), wa_raft_acceptor:op()}],

    %% [Leader, Candidate] Reads accepted since the last log append that
    %%                     establishes a new quorum for those reads.
    pending_reads = 0 :: non_neg_integer(),
    %% [Leader] The queue of accepted commit requests that are waiting to be
    %%          committed and applied for response to the client.
    queued = #{} :: #{wa_raft_log:log_index() => {gen_server:from(), wa_raft_acceptor:priority()}},
    %% [Leader] The index of the next log entry to send in the next heartbeat
    %%          to each peer
    next_indices = #{} :: #{node() => wa_raft_log:log_index()},
    %% [Leader] The index of the latest log entry in each peer's log that is
    %%          confirmed by a heartbeat response to match the local log
    match_indices = #{} :: #{node() => wa_raft_log:log_index()},
    %% [Leader] The index of the latest log entry that has been applied to
    %%          each peer's underlying storage state
    last_applied_indices = #{} :: #{node() => wa_raft_log:log_index()},

    %% [Leader] The timestamp (milliseconds monotonic clock) of the last time
    %%          each peer was sent a heartbeat
    heartbeat_send_ts = #{} :: #{node() => integer()},
    %% [Leader] The timestamp (milliseconds monotonic clock) of the last time
    %%          each peer responded to this RAFT replica with a heartbeat
    %%          reply
    heartbeat_reply_ts = #{} :: #{node() => integer()},
    %% [Leader] The log index of the first log entry appended to the log that
    %%          has a log term matching the current term
    first_current_term_log_index = 0 :: wa_raft_log:log_index(),
    %% [Leader] Information about a currently pending handover of leadership to
    %%          a peer
    handover :: undefined | {node(), reference(), integer()},
    %% [Leader] Whether recent handover activity should suppress the leader
    %%          read lease. `unaffected` = normal; `in_progress` = handover
    %%          started, lease suppressed; `pending_reconfirmation` = handover
    %%          ended ambiguously (timeout), lease suppressed until a fresh
    %%          post-timeout quorum round completes.
    handover_lease_state = unaffected :: unaffected | in_progress | pending_reconfirmation,

    %% [Disabled] The reason for which this RAFT replica was disabled
    disable_reason :: term()
}).
