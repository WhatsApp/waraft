%%% Copyright (c) Meta Platforms, Inc. and affiliates. All rights reserved.
%%%
%%% This source code is licensed under the Apache 2.0 license found in
%%% the LICENSE file in the root directory of this source tree.

-module(wa_raft_server).

-moduledoc """
This module implements RPC handling for the RAFT consensus protocol. See the
RAFT spec at https://raft.github.io/. A wa_raft instance is a participant in
a consensus group. Each participant plays a certain role (follower,
leader or candidate). The mission of a consensus group is to
implement a replicated state machine in a distributed cluster.
""".

-compile(warn_missing_spec_all).
-compile({inline, [require_valid_state/1]}).
-behaviour(gen_statem).

%%------------------------------------------------------------------------------
%% RAFT Server - OTP Supervision
%%------------------------------------------------------------------------------

-export([
    child_spec/1,
    start_link/1
]).

%%------------------------------------------------------------------------------
%% RAFT Server - Public APIs - RAFT Cluster Configuration
%%------------------------------------------------------------------------------

-export([
    latest_config_version/0
]).

%% Inspection of cluster configuration
-export([
    get_config_version/1,
    get_config_participants/1,
    get_config_members/1,
    get_config_full_members/1,
    get_config_witness_members/1,
    get_config_witnesses/1,
    is_data_replica/2,
    is_witness/2
]).

%% Creation and modification of cluster configuration
-export([
    make_config/0,
    make_config/1,
    make_config/2,
    make_config/3,
    normalize_config/1
]).

% Stubbing log entries for witnesses
-export([
    stub_entries_for_witness/1
]).

%% Modification of cluster configuration
-export([
    set_config_members/2,
    set_config_members/3,
    set_config_members/4
]).

%%------------------------------------------------------------------------------
%% RAFT Server - Public APIs
%%------------------------------------------------------------------------------

-export([
    get_current_config/1
]).

-export([
    status/1,
    status/2,
    membership/1
]).

%%------------------------------------------------------------------------------
%% RAFT Server - Internal APIs - Local Options
%%------------------------------------------------------------------------------

-export([
    default_name/2,
    registered_name/2
]).

%%------------------------------------------------------------------------------
%% RAFT Server - Internal APIs - Commands
%%------------------------------------------------------------------------------

-export([
    commit/4,
    read/3,
    read/4,
    snapshot_available/3,
    adjust_config/2,
    adjust_config/3,
    adjust_config/4,
    adjust_membership/3,
    adjust_membership/4,
    refresh_config/1,
    trigger_election/1,
    trigger_election/2,
    promote/2,
    promote/3,
    resign/1,
    handover/1,
    handover/2,
    handover/3,
    handover_candidates/1,
    is_peer_ready/2,
    disable/2,
    enable/1,
    bootstrap/4,
    notify_complete/1
]).

%%------------------------------------------------------------------------------
%% RAFT Server - State Machine Implementation
%%------------------------------------------------------------------------------

%% General callbacks
-export([
    init/1,
    callback_mode/0,
    terminate/3
]).

%% State-specific callbacks
-export([
    stalled/3,
    leader/3,
    follower/3,
    candidate/3,
    disabled/3,
    witness/3
]).

%%------------------------------------------------------------------------------
%% RAFT Server - Test Exports
%%------------------------------------------------------------------------------

-ifdef(TEST).
-export([
    config/1,
    compute_member_quorum/2,
    leader_adjust_config/2
]).
-endif.

%%------------------------------------------------------------------------------
%% RAFT Server - Public Types
%%------------------------------------------------------------------------------

-export_type([
    state/0,
    config/0,
    config_all/0,
    membership/0,
    status/0,
    config_action/0
]).

%%------------------------------------------------------------------------------
%% RAFT Server - Internal Types
%%------------------------------------------------------------------------------

-export_type([
    election_type/0
]).

%%------------------------------------------------------------------------------

-include_lib("eqwalizer/include/eqwalizer.hrl").
-include_lib("wa_raft/include/wa_raft.hrl").
-include_lib("wa_raft/include/wa_raft_logger.hrl").
-include_lib("wa_raft/include/wa_raft_rpc.hrl").

%%------------------------------------------------------------------------------
%% RAFT Server - Public Types
%%------------------------------------------------------------------------------

-type state() ::
    stalled |
    leader |
    follower |
    candidate |
    disabled |
    witness.

-type term_or_offset() :: wa_raft_log:log_term() | current | next | {next, Offset :: pos_integer()}.

-type peer() :: {Name :: atom(), Node :: node()}.
-type membership() :: [peer()].

-type config() ::
    #{
        version := 1,
        participants := membership(),
        membership := membership(),
        witness := membership()
    }.
-type config_all() :: config_v1_all().

-type config_v1_all() ::
    #{
        version := 1,
        participants => membership(),
        membership => membership(),
        witness => membership()
    }.

-type status() :: [status_element()].
-type status_element() ::
      {state, state()}
    | {id, atom()}
    | {peers, [{atom(), {node(), atom()}}]}
    | {partition, wa_raft:partition()}
    | {partition_path, file:filename_all()}
    | {current_term, wa_raft_log:log_term()}
    | {voted_for, node()}
    | {commit_index, wa_raft_log:log_index()}
    | {last_applied, wa_raft_log:log_index()}
    | {leader_name, atom() | undefined}
    | {leader_id, node() | undefined}
    | {leader_quorum_ts, integer() | undefined}
    | {leader_commit_index_ts, integer() | undefined}
    | {pending_high, non_neg_integer()}
    | {pending_low, non_neg_integer()}
    | {pending_read, boolean()}
    | {pending_reads, non_neg_integer()}
    | {queued, non_neg_integer()}
    | {next_indices, #{node() => wa_raft_log:log_index()}}
    | {match_indices, #{node() => wa_raft_log:log_index()}}
    | {log_module, module()}
    | {log_first, wa_raft_log:log_index()}
    | {log_last, wa_raft_log:log_index()}
    | {votes, #{node() => boolean()}}
    | {inflight_applies, non_neg_integer()}
    | {disable_reason, string()}
    | {witness, boolean()}
    | {config, config()}
    | {config_index, wa_raft_log:log_index()}.

%%------------------------------------------------------------------------------
%% RAFT Server - Internal Types
%%------------------------------------------------------------------------------

-type election_type() :: normal | force | allowed.

%%------------------------------------------------------------------------------
%% RAFT Server - Private Types
%%------------------------------------------------------------------------------

-type event() :: rpc() | remote(normalized_procedure()) | command() | internal_event() | timeout_type().

-type rpc() :: ?RAFT_NAMED_RPC(atom(), wa_raft_log:log_term(), atom(), node(), undefined | tuple()).

-type command() :: commit_command() | read_command() | current_config_command() | status_command() |
                   trigger_election_command() | promote_command() | resign_command() | adjust_config_command() |
                   snapshot_available_command() | handover_candidates_command() | handover_command() |
                   enable_command() | disable_command() | bootstrap_command() | notify_complete_command() |
                   is_peer_ready_command().

-type commit_command()              :: ?COMMIT_COMMAND(gen_server:from(), wa_raft_acceptor:op(), wa_raft_acceptor:priority()).
-type read_command()                :: ?READ_COMMAND(gen_server:from(), wa_raft_acceptor:command(), wa_raft_log:log_index() | undefined).
-type current_config_command()      :: ?CURRENT_CONFIG_COMMAND.
-type status_command()              :: ?STATUS_COMMAND.
-type trigger_election_command()    :: ?TRIGGER_ELECTION_COMMAND(term_or_offset()).
-type promote_command()             :: ?PROMOTE_COMMAND(term_or_offset(), boolean()).
-type resign_command()              :: ?RESIGN_COMMAND.
-type adjust_config_command()       :: ?ADJUST_CONFIG_COMMAND(gen_server:from() | undefined, config_action(), wa_raft_log:log_index() | undefined).
-type snapshot_available_command()  :: ?SNAPSHOT_AVAILABLE_COMMAND(string(), wa_raft_log:log_pos()).
-type handover_candidates_command() :: ?HANDOVER_CANDIDATES_COMMAND.
-type handover_command()            :: ?HANDOVER_COMMAND(node() | undefined) | ?HANDOVER_COMMAND(node() | undefined, boolean()).
-type enable_command()              :: ?ENABLE_COMMAND.
-type disable_command()             :: ?DISABLE_COMMAND(term()).
-type bootstrap_command()           :: ?BOOTSTRAP_COMMAND(wa_raft_log:log_pos(), config(), dynamic()).
-type notify_complete_command()     :: ?NOTIFY_COMPLETE_COMMAND().
-type is_peer_ready_command()       :: ?IS_PEER_READY_COMMAND(peer()).

-type internal_event() :: advance_term_event().
-type advance_term_event() :: ?ADVANCE_TERM(wa_raft_log:log_term()).

-type timeout_type() :: election | heartbeat | handover_proceeding.

-type refresh_action() :: refresh.
-type membership_action() ::
    %% Add a new peer to the cluster as a voting member or promote an existing
    %% non-voting participant to a voting member.
    {add, Peer :: peer()} |
    %% Add a new peer or existing non-voting witness participant to the
    %% cluster as a voting witness member.
    {add_witness, Peer :: peer()} |
    %% Add a new peer to the cluster as a non-voting participant.
    {add_participant, Peer :: peer()} |
    %% Add a new peer to the cluster as a non-voting witness participant.
    {add_witness_participant, Peer :: peer()} |
    %% Promote a non-voting participant to a voting member if the participant
    %% is ready. Handles both plain non-voting participants (which become
    %% voting full members) and non-voting witness participants (which
    %% become voting witness members). A participant is ready if it would
    %% be eligible for a handover if it were a voting member.
    {promote_participant_if_ready, Peer :: peer()} |
    %% Remove a voting member's membership and participation or a non-voting
    %% participant's participation from the cluster.
    {remove, Peer :: peer()} |
    %% Remove a voting witness member's membership and participation from the
    %% cluster.
    {remove_witness, Peer :: peer()} |
    %% Demote an existing voting member to a non-voting participant or a
    %% voting witness member to a non-voting witness participant.
    {remove_membership, Peer :: peer()} |
    %% Demote an existing voting member or non-voting participant to a voting
    %% witness member or non-voting witness participant.
    {demote_to_witness, Peer :: peer()}.

-type config_action() :: refresh_action() | membership_action().

%%------------------------------------------------------------------------------

%% Section 5.2. Randomized election timeout for fast election and to avoid split votes
-define(ELECTION_TIMEOUT(State), {state_timeout, random_election_timeout(State), election}).

%% Timeout in milliseconds before the next heartbeat is to be sent by a RAFT leader with no pending log entries
-define(HEARTBEAT_TIMEOUT(State),    {state_timeout, ?RAFT_HEARTBEAT_INTERVAL(State#raft_state.application, State#raft_state.table), heartbeat}).
%% Timeout in milliseconds before the next heartbeat is to be sent by a RAFT leader with pending log entries
-define(COMMIT_BATCH_TIMEOUT(State), {state_timeout, ?RAFT_COMMIT_BATCH_INTERVAL(State#raft_state.application, State#raft_state.table), batch_commit}).

%%------------------------------------------------------------------------------

-define(SERVER_LOG_PREFIX, "Server[~0p, term ~0p, ~0p] ").
-define(SERVER_LOG_FORMAT(Format), ?SERVER_LOG_PREFIX Format).

-define(SERVER_LOG_ARGS(State, Data, Args), [(Data)#raft_state.name, (Data)#raft_state.current_term, require_valid_state(State) | Args]).

% elp:ignore W0002 (unused_macro) - Keeping for consistency
-define(SERVER_LOG_ERROR(Data, Format, Args), ?SERVER_LOG_ERROR(?FUNCTION_NAME, Data, Format, Args)).
-define(SERVER_LOG_ERROR(State, Data, Format, Args), ?RAFT_LOG_ERROR(?SERVER_LOG_FORMAT(Format), ?SERVER_LOG_ARGS(State, Data, Args))).

-define(SERVER_LOG_WARNING(Data, Format, Args), ?SERVER_LOG_WARNING(?FUNCTION_NAME, Data, Format, Args)).
-define(SERVER_LOG_WARNING(State, Data, Format, Args), ?RAFT_LOG_WARNING(?SERVER_LOG_FORMAT(Format), ?SERVER_LOG_ARGS(State, Data, Args))).

-define(SERVER_LOG_NOTICE(Data, Format, Args), ?SERVER_LOG_NOTICE(?FUNCTION_NAME, Data, Format, Args)).
-define(SERVER_LOG_NOTICE(State, Data, Format, Args), ?RAFT_LOG_NOTICE(?SERVER_LOG_FORMAT(Format), ?SERVER_LOG_ARGS(State, Data, Args))).

-define(SERVER_LOG_DEBUG(Data, Format, Args), ?SERVER_LOG_DEBUG(?FUNCTION_NAME, Data, Format, Args)).
-define(SERVER_LOG_DEBUG(State, Data, Format, Args), ?RAFT_LOG_DEBUG(?SERVER_LOG_FORMAT(Format), ?SERVER_LOG_ARGS(State, Data, Args))).

%%------------------------------------------------------------------------------
%% RAFT Server - OTP Supervision
%%------------------------------------------------------------------------------

-spec child_spec(Options :: #raft_options{}) -> supervisor:child_spec().
child_spec(Options) ->
    #{
        id => ?MODULE,
        start => {?MODULE, start_link, [Options]},
        restart => transient,
        shutdown => 30000,
        modules => [?MODULE]
    }.

-spec start_link(Options :: #raft_options{}) -> gen_statem:start_ret().
start_link(#raft_options{server_name = Name} = Options) ->
    gen_statem:start_link({local, Name}, ?MODULE, Options, []).

%%------------------------------------------------------------------------------
%% RAFT Server - Public APIs - RAFT Cluster Configuration
%%------------------------------------------------------------------------------

%% Returns the version number for the latest cluster configuration format that
%% is supported by the current RAFT implementation. All cluster configurations
%% returned by methods used to create or modify cluster configurations in this
%% module will return cluster configurations of this version.
-spec latest_config_version() -> pos_integer().
latest_config_version() ->
    1.

-spec get_config_version(Config :: config() | config_all()) -> pos_integer().
get_config_version(#{version := Version}) ->
    Version.

-spec get_config_participants(Config :: config() | config_all()) -> [#raft_identity{}].
get_config_participants(#{version := 1, participants := Participants}) ->
    [#raft_identity{name = Name, node = Node} || {Name, Node} <- Participants];
get_config_participants(Config) ->
    get_config_members(Config).

-spec get_config_members(Config :: config() | config_all()) -> [#raft_identity{}].
get_config_members(#{version := 1, membership := Members}) ->
    [#raft_identity{name = Name, node = Node} || {Name, Node} <- Members];
get_config_members(_) ->
    [].

-spec get_config_full_members(Config :: config() | config_all()) -> [#raft_identity{}].
get_config_full_members(#{version := 1, membership := Members, witness := Witnesses}) ->
    [#raft_identity{name = Name, node = Node} || {Name, Node} <- Members -- Witnesses];
get_config_full_members(Config) ->
    get_config_members(Config).

-spec get_config_witness_members(Config :: config() | config_all()) -> [#raft_identity{}].
get_config_witness_members(#{version := 1, membership := Members, witness := Witnesses}) ->
    MembersMap = maps:from_keys(Members, []),
    [#raft_identity{name = Name, node = Node} || {Name, Node} = Witness <- Witnesses, maps:is_key(Witness, MembersMap)];
get_config_witness_members(_) ->
    [].

-spec get_config_witnesses(Config :: config() | config_all()) -> [#raft_identity{}].
get_config_witnesses(#{version := 1, witness := Witnesses}) ->
    [#raft_identity{name = Name, node = Node} || {Name, Node} <- Witnesses];
get_config_witnesses(_) ->
    [].

-spec is_data_replica(Identity :: #raft_identity{}, Config :: config() | config_all()) -> boolean().
is_data_replica(Identity, Config) ->
    lists:member(Identity, get_config_participants(Config)) andalso not lists:member(Identity, get_config_witnesses(Config)).

-spec is_witness(Identity :: #raft_identity{}, Config :: config() | config_all()) -> boolean().
is_witness(Identity, Config) ->
    lists:member(Identity, get_config_witnesses(Config)).

%% Create a new cluster configuration with no members.
%% Without any members, this cluster configuration should not be used as
%% the active configuration for a RAFT cluster.
-spec make_config() -> config().
make_config() ->
    #{
        version => 1,
        participants => [],
        membership => [],
        witness => []
    }.

%% Create a new cluster configuration with the provided members.
-spec make_config(Members :: [#raft_identity{}]) -> config().
make_config(Members) ->
    set_config_members(Members, make_config()).

%% Create a new cluster configuration with the provided members and witnesses.
-spec make_config(Members :: [#raft_identity{}], Witnesses :: [#raft_identity{}]) -> config().
make_config(Members, Witnesses) ->
    set_config_members(Members, Witnesses, make_config()).

%% Create a new cluster configuration with the provided participants, members, and witnesses.
%% Any members that are not in the participants list will be included.
-spec make_config(Participants :: [#raft_identity{}], Members :: [#raft_identity{}], Witnesses :: [#raft_identity{}]) -> config().
make_config(Participants, Members, Witnesses) ->
    set_config_members(Participants, Members, Witnesses, make_config()).

%% Replace the set of members in the provided cluster configuration.
%% After replacement, the set of participants will be equal to the provided list of members.
%% After replacement, no witnesses will be set.
%% Will upgrade the cluster configuration to the latest version.
-spec set_config_members(Members :: [#raft_identity{}], ConfigAll :: config() | config_all()) -> config().
set_config_members(Members, ConfigAll) ->
    set_config_members(Members, [], ConfigAll).

%% Replace the set of participants, members and witnesses in the provided cluster configuration.
%% After replacement, the set of participants will be equal to the provided list of members.
%% Will upgrade the cluster configuration to the latest version.
-spec set_config_members(Members :: [#raft_identity{}], Witnesses :: [#raft_identity{}], ConfigAll :: config() | config_all()) -> config().
set_config_members(Members, Witnesses, ConfigAll) ->
    set_config_members(Members, Members, Witnesses, ConfigAll).

%% Replace the set of participants, members, and witnesses in the provided cluster configuration.
%% After replacement, the set of participants will include at least all members.
%% Will upgrade the cluster configuration to the latest version.
-spec set_config_members(Participants :: [#raft_identity{}], Members :: [#raft_identity{}], Witnesses :: [#raft_identity{}], ConfigAll :: config() | config_all()) -> config().
set_config_members(Participants, Members, Witnesses, ConfigAll) ->
    ParticipantPeers = lists:usort([{Name, Node} || #raft_identity{name = Name, node = Node} <- Participants]),
    MemberPeers = lists:usort([{Name, Node} || #raft_identity{name = Name, node = Node} <- Members]),
    WitnessPeers = lists:usort([{Name, Node} || #raft_identity{name = Name, node = Node} <- Witnesses]),
    Config = normalize_config(ConfigAll),
    Config#{
        participants => lists:umerge(ParticipantPeers, MemberPeers),
        membership => MemberPeers,
        witness => WitnessPeers
    }.

%% Attempt to upgrade any configuration from an older configuration version to the
%% latest configuration version if possible.
-spec normalize_config(ConfigAll :: config() | config_all()) -> Config :: config().
normalize_config(#{version := 1} = Config) ->
    Membership = maps:get(membership, Config, []),
    #{
        version => 1,
        participants => maps:get(participants, Config, Membership),
        membership => Membership,
        witness => maps:get(witness, Config, [])
    };
normalize_config(#{version := Version}) ->
    % All valid configurations will contain at least their own version; however,
    % we do not know how to handle configurations with newer versions.
    error({unsupported_version, Version});
normalize_config(#{}) ->
    error(no_version).

%%------------------------------------------------------------------------------
%% RAFT Server - Public APIs
%%------------------------------------------------------------------------------

-spec get_current_config(Server :: gen_statem:server_ref()) -> config().
get_current_config(Server) ->
    gen_statem:call(Server, ?CURRENT_CONFIG_COMMAND, ?RAFT_RPC_CALL_TIMEOUT()).

-spec status(Server :: gen_statem:server_ref()) -> status().
status(Server) ->
    gen_statem:call(Server, ?STATUS_COMMAND, ?RAFT_RPC_CALL_TIMEOUT()).

-spec status
    (Server :: gen_statem:server_ref(), Key :: atom()) -> Value :: dynamic();
    (Server :: gen_statem:server_ref(), Keys :: [atom()]) -> Value :: [dynamic()].
status(Server, Key) when is_atom(Key) ->
    hd(status(Server, [Key]));
status(Server, Keys) when is_list(Keys) ->
    case status(Server) of
        [_|_] = Status ->
            [proplists:get_value(Key, Status, undefined) || Key <- Keys];
        _ ->
            lists:duplicate(length(Keys), undefined)
    end.

-spec membership(Service :: gen_statem:server_ref()) -> undefined | [#raft_identity{}].
membership(Service) ->
    case proplists:get_value(config, status(Service), undefined) of
        undefined -> undefined;
        Config    -> get_config_members(Config)
    end.

%%------------------------------------------------------------------------------
%% RAFT Server - Internal APIs - Local Options
%%------------------------------------------------------------------------------

%% Get the default name for the RAFT server associated with the provided
%% RAFT partition.
-spec default_name(Table :: wa_raft:table(), Partition :: wa_raft:partition()) -> Name :: atom().
default_name(Table, Partition) ->
    % elp:ignore W0023 bounded atom, one per table/partition at startup
    binary_to_atom(<<"raft_server_", (atom_to_binary(Table))/binary, "_", (integer_to_binary(Partition))/binary>>).

%% Get the registered name for the RAFT server associated with the provided
%% RAFT partition or the default name if no registration exists.
-spec registered_name(Table :: wa_raft:table(), Partition :: wa_raft:partition()) -> Name :: atom().
registered_name(Table, Partition) ->
    case wa_raft_part_sup:options(Table, Partition) of
        undefined -> default_name(Table, Partition);
        Options   -> Options#raft_options.server_name
    end.

%%------------------------------------------------------------------------------
%% RAFT Server - Internal APIs - Commands
%%------------------------------------------------------------------------------

-spec commit(
    Server :: gen_statem:server_ref(),
    From :: gen_server:from(),
    Op :: wa_raft_acceptor:op(),
    Priority :: wa_raft_acceptor:priority()
) -> ok.
commit(Server, From, Op, Priority) ->
    gen_statem:cast(Server, ?COMMIT_COMMAND(From, Op, Priority)).

-spec read(
    Server :: gen_statem:server_ref(),
    From :: gen_server:from(),
    Command :: wa_raft_acceptor:command()
) -> ok.
read(Server, From, Command) ->
    read(Server, From, Command, undefined).

-spec read(
    Server :: gen_statem:server_ref(),
    From :: gen_server:from(),
    Command :: wa_raft_acceptor:command(),
    MinIndex :: wa_raft_log:log_index() | undefined
) -> ok.
read(Server, From, Command, MinIndex) ->
    gen_statem:cast(Server, ?READ_COMMAND(From, Command, MinIndex)).

-spec snapshot_available(
    Server :: gen_statem:server_ref(),
    Root :: file:filename(),
    Position :: wa_raft_log:log_pos()
) -> ok | {error, Reason :: term()}.
snapshot_available(Server, Root, Position) ->
    % Use the storage call timeout because this command requires the RAFT
    % server to make a potentially expensive call against the RAFT storage
    % server to complete.
    gen_statem:call(Server, ?SNAPSHOT_AVAILABLE_COMMAND(Root, Position), ?RAFT_STORAGE_CALL_TIMEOUT()).

-spec adjust_config(Server :: gen_statem:server_ref(), Action :: config_action()) ->
    {ok, Position :: wa_raft_log:log_pos()} | {error, Reason :: term()}.
adjust_config(Server, Action) ->
    adjust_config(Server, Action, undefined).

-spec adjust_config(
    Server :: gen_statem:server_ref(),
    Action :: config_action(),
    Index :: wa_raft_log:log_index() | undefined
) -> {ok, Position :: wa_raft_log:log_pos()} | {error, Reason :: term()}.
adjust_config(Server, Action, Index) ->
    gen_statem:call(Server, ?ADJUST_CONFIG_COMMAND(undefined, Action, Index), ?RAFT_RPC_CALL_TIMEOUT()).

-spec adjust_config(
    Server :: gen_statem:server_ref(),
    From :: gen_server:from(),
    Action :: config_action(),
    Index :: wa_raft_log:log_index() | undefined
) -> ok.
adjust_config(Server, From, Action, Index) ->
    gen_statem:cast(Server, ?ADJUST_CONFIG_COMMAND(From, Action, Index)).

-spec adjust_membership(
    Server :: gen_statem:server_ref(),
    Action :: add | add_witness | remove | remove_witness,
    Peer :: peer()
) -> {ok, Position :: wa_raft_log:log_pos()} | {error, Reason :: term()}.
adjust_membership(Server, Action, Peer) ->
    adjust_config(Server, {Action, Peer}).

-spec adjust_membership(
    Server :: gen_statem:server_ref(),
    Action :: add | add_witness | remove | remove_witness,
    Peer :: peer(),
    ConfigIndex :: wa_raft_log:log_index() | undefined
) -> {ok, Position :: wa_raft_log:log_pos()} | {error, Reason :: term()}.
adjust_membership(Server, Action, Peer, ConfigIndex) ->
    adjust_config(Server, {Action, Peer}, ConfigIndex).

-spec refresh_config(Server :: gen_statem:server_ref()) ->
    {ok, Position :: wa_raft_log:log_pos()} | {error, Reason :: term()}.
refresh_config(Server) ->
    adjust_config(Server, refresh).

%% Request the specified RAFT server to start an election in the next term.
-spec trigger_election(Server :: gen_statem:server_ref()) -> ok | {error, Reason :: term()}.
trigger_election(Server) ->
    trigger_election(Server, current).

%% Request the specified RAFT server to trigger a new election in the term *after* the specified term.
-spec trigger_election(Server :: gen_statem:server_ref(), Term :: term_or_offset()) -> ok | {error, Reason :: term()}.
trigger_election(Server, Term) ->
    gen_statem:call(Server, ?TRIGGER_ELECTION_COMMAND(Term), ?RAFT_RPC_CALL_TIMEOUT()).

%% Request the specified RAFT server to promote itself to leader of the specified term.
-spec promote(Server :: gen_statem:server_ref(), Term :: term_or_offset()) -> ok | {error, Reason :: term()}.
promote(Server, Term) ->
    promote(Server, Term, false).

-spec promote(Server :: gen_statem:server_ref(), Term :: term_or_offset(), Force :: boolean()) -> ok | {error, Reason :: term()}.
promote(Server, Term, Force) ->
    gen_statem:call(Server, ?PROMOTE_COMMAND(Term, Force), ?RAFT_RPC_CALL_TIMEOUT()).

-spec resign(Server :: gen_statem:server_ref()) -> ok | {error, Reason :: term()}.
resign(Server) ->
    gen_statem:call(Server, ?RESIGN_COMMAND, ?RAFT_RPC_CALL_TIMEOUT()).

%% Instruct a RAFT leader to attempt a handover to a random handover candidate.
-spec handover(Server :: gen_statem:server_ref()) -> ok.
handover(Server) ->
    gen_statem:cast(Server, ?HANDOVER_COMMAND(undefined)).

%% Instruct a RAFT leader to attempt a handover to the specified peer node.
%% If an `undefined` peer node is specified, then handover to a random handover candidate.
%% Returns which peer node the handover was sent to or otherwise an error.
-spec handover(Server :: gen_statem:server_ref(), Peer :: node() | undefined) -> {ok, Peer :: node()} | {error, Reason :: term()}.
handover(Server, Peer) ->
    gen_statem:call(Server, ?HANDOVER_COMMAND(Peer), ?RAFT_RPC_CALL_TIMEOUT()).

%% Force bypasses the normal peer lag threshold. When the peer is `undefined`,
%% forced handover selects the full member with the most replicated log entries.
-spec handover(Server :: gen_statem:server_ref(), Peer :: node() | undefined, Force :: boolean()) ->
    {ok, Peer :: node()} | {error, Reason :: term()}.
handover(Server, Peer, false) ->
    handover(Server, Peer);
handover(Server, Peer, true) ->
    gen_statem:call(Server, ?HANDOVER_COMMAND(Peer, true), ?RAFT_RPC_CALL_TIMEOUT()).

-spec handover_candidates(Server :: gen_statem:server_ref()) -> {ok, Candidates :: [node()]} | {error, Reason :: term()}.
handover_candidates(Server) ->
    gen_statem:call(Server, ?HANDOVER_CANDIDATES_COMMAND, ?RAFT_RPC_CALL_TIMEOUT()).

-spec is_peer_ready(Server :: gen_statem:server_ref(), Peer :: peer()) -> ok | {error, Reason :: term()}.
is_peer_ready(Server, Peer) ->
    gen_statem:call(Server, ?IS_PEER_READY_COMMAND(Peer), ?RAFT_RPC_CALL_TIMEOUT()).

-spec disable(Server :: gen_statem:server_ref(), Reason :: term()) -> ok | {error, ErrorReason :: atom()}.
disable(Server, Reason) ->
    gen_statem:call(Server, ?DISABLE_COMMAND(Reason), ?RAFT_RPC_CALL_TIMEOUT()).

-spec enable(Server :: gen_statem:server_ref()) -> ok | {error, ErrorReason :: atom()}.
enable(Server) ->
    gen_statem:call(Server, ?ENABLE_COMMAND, ?RAFT_RPC_CALL_TIMEOUT()).

-spec bootstrap(
    Server :: gen_statem:server_ref(),
    Position :: wa_raft_log:log_pos(),
    Config :: config(),
    Data :: dynamic()
) -> ok | {error, Reason :: term()}.
bootstrap(Server, Position, Config, Data) ->
    gen_statem:call(Server, ?BOOTSTRAP_COMMAND(Position, Config, Data), ?RAFT_STORAGE_CALL_TIMEOUT()).

-spec notify_complete(Server :: gen_statem:server_ref()) -> ok.
notify_complete(Server) ->
    gen_statem:cast(Server, ?NOTIFY_COMPLETE_COMMAND()).

%%------------------------------------------------------------------------------
%% RAFT Server - State Machine Implementation - Logging
%%------------------------------------------------------------------------------

-spec require_valid_state(state()) -> state().
require_valid_state(State) ->
    State.

%%------------------------------------------------------------------------------
%% RAFT Server - State Machine Implementation - General Callbacks
%%------------------------------------------------------------------------------

-spec init(Options :: #raft_options{}) -> gen_statem:init_result(state()).
init(
    #raft_options{
        application = Application,
        table = Table,
        partition = Partition,
        self = Self,
        identifier = Identifier,
        database = PartitionPath,
        label_module = LabelModule,
        distribution_module = DistributionModule,
        log_name = Log,
        server_name = Name,
        storage_name = Storage
    } = Options
) ->
    process_flag(trap_exit, true),
    rand:seed(exsp, {erlang:monotonic_time(), erlang:time_offset(), erlang:unique_integer()}),

    ?RAFT_LOG_NOTICE("Server[~0p] starting with options ~0p", [Name, Options]),

    % This increases the potential overhead of sending messages to the server;
    % however, this can protect the server from GC overhead
    % and other memory-related issues when receiving log entries.
    ?RAFT_CONFIG(raft_server_message_queue_off_heap, true) andalso
        process_flag(message_queue_data, off_heap),

    % Open storage and the log
    {ok, Last} = wa_raft_storage:open(Storage),
    {ok, View} = wa_raft_log:open(Log, Last),

    LocalMTimeMs = erlang:monotonic_time(millisecond),
    Data0 = #raft_state{
        application = Application,
        name = Name,
        self = Self,
        identifier = Identifier,
        table = Table,
        partition = Partition,
        partition_path = PartitionPath,
        log_view = View,
        queues = wa_raft_queue:queues(Options),
        label_module = LabelModule,
        last_label = undefined,
        distribution_module = DistributionModule,
        storage = Storage,
        commit_index = Last#raft_log_pos.index,
        last_applied = Last#raft_log_pos.index,
        current_term = Last#raft_log_pos.term,
        state_start_ts = LocalMTimeMs
    },
    Data1 = load_config(Data0),
    % TODO T246543655 When we have proper error handling for data corruption
    %                 vs. stalled server then handle {error, Reason} type
    %                 returns from load_state.
    Data2 = case wa_raft_durable_state:load(Data1) of
        {ok, Loaded} -> Loaded;
        _            -> Data1
    end,

    EpochTs = case Data2#raft_state.cached_config of
        undefined -> undefined;
        _ ->
            case is_single_member(Self, config(Data2)) of
                true -> undefined;
                false -> LocalMTimeMs + startup_grace(Data2)
            end
    end,
    Data3 = Data2#raft_state{quorum_epoch_ts = EpochTs},
    CurrentTerm = Data3#raft_state.current_term,
    InitialState = initial_state(Data3),

    wa_raft_info:set_current_term_info(Table, Partition, CurrentTerm, undefined, undefined),
    wa_raft_info:set_status(Table, Partition, InitialState, false, true, true),

    {ok, InitialState, Data3}.

-spec callback_mode() -> gen_statem:callback_mode_result().
callback_mode() ->
    [state_functions, state_enter].

-spec terminate(Reason :: term(), State :: state(), Data :: #raft_state{}) -> ok.
terminate(Reason, State, #raft_state{name = Name, table = Table, partition = Partition, handover = Handover} = Data0) ->
    ?SERVER_LOG_NOTICE(State, Data0, "terminating due to ~0P", [Reason, 20]),
    case Handover of
        {Peer, _, _} -> cancel_pending_and_queued({error, {notify_redirect, Peer}}, Data0);
        undefined    -> cancel_pending_and_queued({error, not_leader}, Data0)
    end,
    wa_raft_durable_state:sync(Data0),
    wa_raft_info:clear(Table, Partition, Name),
    ok.

%%------------------------------------------------------------------------------
%% RAFT Server - State Machine Implementation - Procedure Call Marshalling
%%------------------------------------------------------------------------------

%% A macro that destructures the identity record indicating that the
%% relevant procedure should be refactored to treat identities
%% opaquely.
-define(IDENTITY_REQUIRES_MIGRATION(Name, Node), #raft_identity{name = Name, node = Node}).

-type remote(Call) :: ?REMOTE(#raft_identity{}, Call).
-type procedure()  :: ?PROCEDURE(atom(), tuple()).

-type normalized_procedure() :: append_entries() | append_entries_response() | request_pre_vote() | pre_vote() | request_vote() | vote() | handover() | handover_proceeding() | handover_proceeding_response() | handover_failed() | notify_term().
-type append_entries()          :: ?APPEND_ENTRIES         (wa_raft_log:log_index(), wa_raft_log:log_term(), [wa_raft_log:log_entry() | binary()], wa_raft_log:log_index(), wa_raft_log:log_index(), integer() | undefined).
-type append_entries_response() :: ?APPEND_ENTRIES_RESPONSE(wa_raft_log:log_index(), boolean(), wa_raft_log:log_index(), wa_raft_log:log_index() | undefined, integer() | undefined).
-type request_pre_vote()        :: ?REQUEST_PRE_VOTE       (reference()).
-type pre_vote()                :: ?PRE_VOTE               (reference(), boolean(), wa_raft_log:log_index(), wa_raft_log:log_term()).
-type request_vote()            :: ?REQUEST_VOTE           (election_type(), wa_raft_log:log_index(), wa_raft_log:log_term(), integer() | undefined).
-type vote()                    :: ?VOTE                   (boolean(), integer() | undefined).
-type handover()                :: ?HANDOVER               (reference(), wa_raft_log:log_index(), wa_raft_log:log_term(), [wa_raft_log:log_entry() | binary()]) | ?HANDOVER(reference(), wa_raft_log:log_index(), wa_raft_log:log_term(), [wa_raft_log:log_entry() | binary()], boolean()).
-type handover_proceeding() :: ?HANDOVER_PROCEEDING(reference()).
-type handover_proceeding_response() :: ?HANDOVER_PROCEEDING_RESPONSE(reference()).
-type handover_failed()         :: ?HANDOVER_FAILED        (reference()).
-type notify_term()             :: ?NOTIFY_TERM            ().

-spec protocol() -> #{atom() => procedure()}.
protocol() ->
    #{
        ?APPEND_ENTRIES          => ?APPEND_ENTRIES(0, 0, [], 0, 0, undefined),
        ?APPEND_ENTRIES_RESPONSE => ?APPEND_ENTRIES_RESPONSE(0, false, 0, undefined, undefined),
        ?REQUEST_PRE_VOTE        => ?REQUEST_PRE_VOTE(undefined),
        ?PRE_VOTE                => ?PRE_VOTE(undefined, false, 0, 0),
        ?REQUEST_VOTE            => ?REQUEST_VOTE(normal, 0, 0, undefined),
        ?VOTE                    => ?VOTE(false, undefined),
        ?HANDOVER                => ?HANDOVER(undefined, 0, 0, [], false),
        ?HANDOVER_PROCEEDING => ?HANDOVER_PROCEEDING(undefined),
        ?HANDOVER_PROCEEDING_RESPONSE => ?HANDOVER_PROCEEDING_RESPONSE(undefined),
        ?HANDOVER_FAILED         => ?HANDOVER_FAILED(undefined)
    }.

-spec handle_rpc(
    Type :: gen_statem:event_type(),
    RPC :: rpc(),
    State :: state(),
    Data :: #raft_state{}
) -> gen_statem:event_handler_result(state(), #raft_state{}).

handle_rpc(Type, ?RAFT_NAMED_RPC(Procedure, Term, SenderName, SenderNode, Payload) = Event, State, #raft_state{} = Data) ->
    handle_rpc_impl(Type, Event, Procedure, Term, #raft_identity{name = SenderName, node = SenderNode}, Payload, State, Data);
handle_rpc(_, RPC = ?DYN, State, #raft_state{table = Table} = Data) ->
    ?RAFT_COUNT(Table, {'rpc.unrecognized', State}),
    ?SERVER_LOG_NOTICE(State, Data, "receives unknown RPC format ~0P", [RPC, 20]),
    keep_state_and_data.

-spec handle_rpc_impl(
    Type :: gen_statem:event_type(),
    Event :: rpc(),
    Key :: atom(),
    Term :: wa_raft_log:log_term(),
    Sender :: #raft_identity{},
    Payload :: undefined | tuple(),
    State :: state(),
    Data :: #raft_state{}
) -> gen_statem:event_handler_result(state(), #raft_state{}).

%% [Protocol] Undefined payload should be treated as an empty tuple
handle_rpc_impl(Type, Event, Key, Term, Sender, undefined, State, Data) ->
    handle_rpc_impl(Type, Event, Key, Term, Sender, {}, State, Data);
%% [General Rules] Discard any incoming RPCs with a term older than the current term
handle_rpc_impl(_, _, Key, Term, Sender, _, State, #raft_state{current_term = CurrentTerm} = Data) when Term < CurrentTerm ->
    ?SERVER_LOG_NOTICE(State, Data, "dropping stale ~0p from ~0p with old term ~0p.", [Key, Sender, Term]),
    State =/= disabled andalso send_rpc(Sender, ?NOTIFY_TERM(), Data),
    keep_state_and_data;
%% [PreVote RPC] Pre-vote requests are processed without checking term
handle_rpc_impl(Type, _, ?REQUEST_PRE_VOTE, _, Sender, Payload, State, Data) ->
    handle_rpc_normalization(Type, ?REQUEST_PRE_VOTE, Sender, Payload, State, Data);
%% [RequestVote RPC] RAFT servers should ignore vote requests with reason `normal`
%%                   if it knows about a currently active leader even if the vote
%%                   request has a newer term. A leader is only active if it is
%%                   replicating to peers so we check if we have recently received
%%                   a heartbeat. (4.2.3)
handle_rpc_impl(Type, Event, ?REQUEST_VOTE, Term, Sender, Payload, State, #raft_state{table = Table} = Data) when is_tuple(Payload), element(1, Payload) =:= normal ->
    LocalMTimeMs = erlang:monotonic_time(millisecond),
    case leader_contact_expired(LocalMTimeMs, Data) andalso quorum_epoch_elapsed(LocalMTimeMs, Data) of
        true ->
            % Neither startup nor recent leader contact still protects this replica.
            % Continue the vote request with the special 'allowed' election type.
            handle_rpc_impl(Type, Event, ?REQUEST_VOTE, Term, Sender, setelement(1, Payload, allowed), State, Data);
        false ->
            ?RAFT_COUNT(Table, 'server.request_vote.drop'),
            ?SERVER_LOG_DEBUG(
                State,
                Data,
                "rejecting normal vote request from ~p because election protection is active "
                "(leader delay ~p ms, election grace ~p ms, quorum epoch ~p ms, local time ~p ms).",
                [Sender, leader_delay(LocalMTimeMs, Data), ?RAFT_ELECTION_TIMEOUT_MIN(Data#raft_state.application, Table),
                 Data#raft_state.quorum_epoch_ts, LocalMTimeMs]
            ),
            % For forwards and backwards compatibility, attempt to extract the timestamp to
            % echo back to the sender.
            CandidateMTimeMs =
                try element(4, Payload) of
                    Ts when is_integer(Ts) -> Ts;
                    _ -> undefined
                catch
                    _:_ -> undefined
                end,
            send_rpc(Sender, Term, ?VOTE(false, CandidateMTimeMs), Data),
            keep_state_and_data
    end;
%% [General Rules] Advance to the newer term and reset state when seeing a newer term in an incoming RPC
handle_rpc_impl(Type, Event, _, Term, _, _, _, #raft_state{current_term = CurrentTerm}) when Term > CurrentTerm ->
    {keep_state_and_data, [{next_event, internal, ?ADVANCE_TERM(Term)}, {next_event, Type, Event}]};
%% [NotifyTerm RPC] Drop NotifyTerm RPCs with matching term
handle_rpc_impl(_, _, ?NOTIFY_TERM, _, _, _, _, #raft_state{}) ->
    keep_state_and_data;
%% [Protocol] Continue with normalization
handle_rpc_impl(Type, _, Key, _, Sender, Payload, State, Data) when is_tuple(Payload) ->
    handle_rpc_normalization(Type, Key, Sender, Payload, State, Data).

-spec handle_rpc_normalization(
    Type :: gen_statem:event_type(),
    Key :: atom(),
    Sender :: #raft_identity{},
    Payload :: undefined | tuple(),
    State :: state(),
    Data :: #raft_state{}
) -> gen_statem:event_handler_result(state(), #raft_state{}).

%% [Protocol] Convert any valid remote procedure call to the appropriate local procedure call.
handle_rpc_normalization(Type, Key, Sender, Payload, State, #raft_state{table = Table} = Data) when is_tuple(Payload) ->
    case protocol() of
        #{Key := ?PROCEDURE(Procedure, Defaults)} ->
            handle_procedure(Type, ?REMOTE(Sender, ?PROCEDURE(Procedure, defaultize_payload(Defaults, Payload))), State, Data);
        #{} ->
            ?RAFT_COUNT(Table, {'rpc.unknown', State}),
            ?SERVER_LOG_DEBUG(State, Data, "receives unknown RPC type ~0p with payload ~0P", [Key, Payload, 25]),
            keep_state_and_data
    end.

-spec handle_procedure(
    Type :: gen_statem:event_type(),
    ProcedureCall :: remote(procedure()),
    State :: state(),
    Data :: #raft_state{}
) -> gen_statem:event_handler_result(state(), #raft_state{}).

handle_procedure(_, ?REMOTE(Sender, ?HANDOVER_PROCEEDING(Ref)), _, Data) when is_reference(Ref) ->
    send_rpc(Sender, ?HANDOVER_PROCEEDING_RESPONSE(Ref), Data),
    keep_state_and_data;
%% Only a matching response in follower state may authorize force votes.
handle_procedure(Type, ?REMOTE(_, ?HANDOVER_PROCEEDING_RESPONSE(_)) = Procedure, follower, Data) ->
    {keep_state, Data, {next_event, Type, Procedure}};
handle_procedure(_, ?REMOTE(_, ?HANDOVER_PROCEEDING_RESPONSE(_)), _, _) ->
    keep_state_and_data;
%% [AppendEntries RPC] If we haven't discovered leader for this term, record it
handle_procedure(Type, ?REMOTE(Sender, ?APPEND_ENTRIES(_, _, _, _, _, _)) = Procedure, State, #raft_state{leader = undefined} = Data) ->
    ?SERVER_LOG_NOTICE(State, Data, "leader is now ~0p.", [identity_to_server(Sender)]),
    NewData = Data#raft_state{leader = Sender},
    update_current_term_info(State, NewData),
    {keep_state, NewData, {next_event, Type, Procedure}};
%% [Handover][Handover RPC] If we haven't discovered leader for this term, record it
handle_procedure(Type, ?REMOTE(Sender, ?HANDOVER(_, _, _, _, _)) = Procedure, State, #raft_state{leader = undefined} = Data) ->
    ?SERVER_LOG_NOTICE(State, Data, "leader is now ~0p.", [identity_to_server(Sender)]),
    NewData = Data#raft_state{leader = Sender},
    update_current_term_info(State, NewData),
    {keep_state, NewData, {next_event, Type, Procedure}};
handle_procedure(Type, Procedure, _, #raft_state{}) ->
    {keep_state_and_data, {next_event, Type, Procedure}}.

-spec defaultize_payload(Defaults :: tuple(), Payload :: tuple()) -> tuple().
defaultize_payload(Defaults, Payload) ->
    defaultize_payload(Defaults, Payload, tuple_size(Defaults), tuple_size(Payload)).

-spec defaultize_payload(tuple(), tuple(), non_neg_integer(), non_neg_integer()) -> tuple().
defaultize_payload(_, Payload, N, N) ->
    Payload;
defaultize_payload(Defaults, Payload, N, M) when N > M ->
    defaultize_payload(Defaults, erlang:insert_element(M + 1, Payload, element(M + 1, Defaults)), N, M + 1);
defaultize_payload(Defaults, Payload, N, M) when N < M ->
    defaultize_payload(Defaults, erlang:delete_element(M, Payload), N, M - 1).

%%------------------------------------------------------------------------------
%% RAFT Server - State Machine Implementation - Stalled State
%%------------------------------------------------------------------------------
%% The stalled state is an extension to the RAFT protocol designed to handle
%% situations in which a replica of the FSM is lost or replaced within a RAFT
%% cluster without being removed from the cluster membership. As the replica of
%% the FSM stored before the machine was lost or replaced could have been a
%% critical member of a quorum, it is important to ensure that the replacement
%% does not support a different result for any quorums before it receives a
%% fresh copy of the FSM state and log that is guaranteed to reflect any
%% quorums that the machine supported before it was lost or replaced.
%%
%% This is achieved by preventing a stalled node from participating in quorum
%% for both log entries and election. A leader of the cluster must provide a
%% fresh copy of its FSM state before the stalled node can return to normal
%% operation.
%%------------------------------------------------------------------------------

-spec stalled
    (
        Type :: enter,
        LastState :: state(),
        Data :: #raft_state{}
    ) -> gen_statem:state_enter_result(state(), #raft_state{});
    (
        Type :: gen_statem:event_type(),
        Event :: event(),
        Data :: #raft_state{}
    ) -> gen_statem:event_handler_result(state(), #raft_state{}).

stalled(enter, LastState, #raft_state{table = Table} = State) ->
    ?RAFT_COUNT(Table, 'stalled.enter'),

    ?FUNCTION_NAME =/= LastState andalso
        ?SERVER_LOG_NOTICE(State, "becomes stalled from state ~0p.", [LastState]),
    {keep_state, enter_state(?FUNCTION_NAME, State)};

%% [Internal] Advance to newer term when requested
stalled(internal, ?ADVANCE_TERM(NewTerm), #raft_state{table = Table, current_term = CurrentTerm} = State) when NewTerm > CurrentTerm ->
    ?RAFT_COUNT(Table, 'stalled.advance_term'),
    ?SERVER_LOG_NOTICE(State, "advancing to new term ~0p.", [NewTerm]),
    {repeat_state, advance_term(?FUNCTION_NAME, NewTerm, undefined, State)};

%% [Protocol] Parse any RPCs in network formats
stalled(Type, Event, #raft_state{} = State) when is_tuple(Event), element(1, Event) =:= rpc ->
    handle_rpc(Type, Event, ?FUNCTION_NAME, State);

%% [AppendEntries RPC] Stalled nodes always discard heartbeats
stalled(_, ?REMOTE(Sender, ?APPEND_ENTRIES(PrevLogIndex, _, _, LeaderCommitIndex, _, LeaderMTimeMs)), #raft_state{} = State) ->
    %% Stalled clause rejects the AppendEntries (it cannot adopt log
    %% entries), but it now records both the leader's commit index and the
    %% timestamp so that a follower/witness transition inherits fresh
    %% liveness evidence for `leader_delay/2` and the promote-gate.
    NewState = State#raft_state{
        leader_commit_index = LeaderCommitIndex,
        leader_commit_index_ts = erlang:monotonic_time(millisecond)
    },
    send_rpc(Sender, ?APPEND_ENTRIES_RESPONSE(PrevLogIndex, false, 0, 0, LeaderMTimeMs), NewState),
    {keep_state, NewState};

stalled({call, From}, ?TRIGGER_ELECTION_COMMAND(_), #raft_state{} = State) ->
    ?SERVER_LOG_WARNING(State, "cannot start an election.", []),
    {keep_state_and_data, {reply, From, {error, invalid_state}}};

stalled({call, From}, ?PROMOTE_COMMAND(_, _), #raft_state{} = State) ->
    ?SERVER_LOG_WARNING(State, "cannot be promoted to leader.", []),
    {keep_state_and_data, {reply, From, {error, invalid_state}}};

stalled(
    {call, From},
    ?BOOTSTRAP_COMMAND(#raft_log_pos{index = Index, term = Term} = Position, Config, Data),
    #raft_state{
        self = Self,
        partition_path = PartitionPath,
        storage = Storage,
        current_term = CurrentTerm,
        last_applied = LastApplied
    } = State0
) ->
    case LastApplied =:= 0 of
        true ->
            ?SERVER_LOG_NOTICE(State0, "attempting bootstrap at ~0p:~0p with config ~0p and data ~0P.", [Index, Term, Config, Data, 30]),
            Path = filename:join(PartitionPath, io_lib:format("snapshot.~0p.~0p.bootstrap.tmp", [Index, Term])),
            try
                ok = wa_raft_storage:make_empty_snapshot(Storage, Path, Position, Config, Data),
                State1 = open_snapshot(Path, Position, State0),
                AdjustedTerm = max(1, Term),
                case AdjustedTerm > CurrentTerm of
                    true ->
                        case is_single_member(Self, config(State1)) of
                            true ->
                                State2 = advance_term(?FUNCTION_NAME, AdjustedTerm, node(), State1),
                                ?SERVER_LOG_NOTICE(State2, "switching to leader as sole member after successful bootstrap.", []),
                                {next_state, leader, State2, {reply, From, ok}};
                            false ->
                                State2 = advance_term(?FUNCTION_NAME, AdjustedTerm, undefined, State1),
                                ?SERVER_LOG_NOTICE(State2, "switching to follower after successful bootstrap.", []),
                                {next_state, follower_or_witness(State2), State2, {reply, From, ok}}
                        end;
                    false ->
                        ?SERVER_LOG_NOTICE(State1, "switching to follower after successful bootstrap.", []),
                        {next_state, follower_or_witness(State1), State1, {reply, From, ok}}
                end
            catch
                _:Reason ->
                    ?SERVER_LOG_WARNING(State0, "failed to bootstrap due to ~0P.", [Reason, 20]),
                    {keep_state_and_data, {reply, From, {error, Reason}}}
            after
                try file:del_dir_r(Path)
                catch _:_ -> ok
                end
            end;
        false ->
            ?SERVER_LOG_NOTICE(State0, "at ~0p rejecting request to bootstrap with data.", [LastApplied]),
            {keep_state_and_data, {reply, From, {error, rejected}}}
    end;

stalled(
    Type,
    ?SNAPSHOT_AVAILABLE_COMMAND(Root, #raft_log_pos{index = SnapshotIndex, term = SnapshotTerm} = SnapshotPos),
    #raft_state{
        current_term = CurrentTerm,
        last_applied = LastApplied
    } = State0
) ->
    case SnapshotIndex > LastApplied orelse LastApplied =:= 0 of
        true ->
            try
                ?SERVER_LOG_NOTICE(State0, "applying snapshot at ~0p:~0p.", [SnapshotIndex, SnapshotTerm]),
                State1 = open_snapshot(Root, SnapshotPos, State0),
                State2 = case SnapshotTerm > CurrentTerm of
                    true -> advance_term(?FUNCTION_NAME, SnapshotTerm, undefined, State1);
                    false -> State1
                end,
                % At this point, we assume that we received some cluster membership configuration from
                % our peer so it is safe to transition to an operational state.
                reply(Type, ok),
                {next_state, follower_or_witness(State2), State2}
            catch
                _:Reason ->
                    ?SERVER_LOG_WARNING(State0, "failed to load available snapshot ~0p due to ~0P", [Root, Reason, 20]),
                    reply(Type, {error, Reason}),
                    keep_state_and_data
            end;
        false ->
            ?SERVER_LOG_NOTICE(State0, "at ~0p ignoring old snapshot at ~0p:~0p", [LastApplied, SnapshotIndex, SnapshotTerm]),
            reply(Type, {error, rejected}),
            keep_state_and_data
    end;

%% [Command] Defer to common handling for generic RAFT server commands
stalled(Type, ?RAFT_COMMAND(_, _) = Event, #raft_state{} = State) ->
    command(?FUNCTION_NAME, Type, Event, State);

%% [Fallback] Report unhandled events
stalled(Type, Event, #raft_state{} = State) ->
    ?SERVER_LOG_WARNING(State, "did not know how to handle ~0p event ~0P", [Type, Event, 20]),
    keep_state_and_data.

%%------------------------------------------------------------------------------
%% RAFT Server - State Machine Implementation - Leader State
%%------------------------------------------------------------------------------
%% In a RAFT cluster, the leader of a RAFT term is a replica that has received
%% a quorum of votes from the cluster in that RAFT term, establishing it as the
%% unique coordinator for that RAFT term. The leader is responsible for
%% accepting and replicating new log entries to progress the state of the FSM.
%%------------------------------------------------------------------------------

-spec leader
    (
        Type :: enter,
        LastState :: state(),
        Data :: #raft_state{}
    ) -> gen_statem:state_enter_result(state(), #raft_state{});
    (
        Type :: gen_statem:event_type(),
        Event :: event(),
        Data :: #raft_state{}
    ) -> gen_statem:event_handler_result(state(), #raft_state{}).

leader(enter, LastState, #raft_state{table = Table, log_view = View} = State0) ->
    ?RAFT_COUNT(Table, 'leader.enter'),
    ?FUNCTION_NAME =/= LastState andalso
        ?SERVER_LOG_NOTICE(State0, "becomes leader from state ~0p.", [LastState]),

    % Setup leader state
    State1 = enter_state(?FUNCTION_NAME, State0),

    % Attempt to refresh the label state as necessary for new log entries
    LastLogIndex = wa_raft_log:last_index(View),
    State2 = case wa_raft_log:get(View, LastLogIndex) of
        {ok, {_, {_, LastLabel, _}}} ->
            State1#raft_state{last_label = LastLabel};
        {ok, {_, undefined}} ->
            % The RAFT log could have been reset (i.e. after snapshot installation).
            % In such a case load the log label state from storage.
            LastLabel = load_label_state(State1),
            State1#raft_state{last_label = LastLabel};
        {ok, _} ->
            State1#raft_state{last_label = undefined}
    end,

    % At the start of a new term, the leader should append at least one log
    % entry to start the process of establishing the first quorum in the new
    % term.
    State3 = State2#raft_state{
        first_current_term_log_index = LastLogIndex + 1,
        handover_lease_state = unaffected
    },
    State4 = case has_pending_commits(State3) of
        true ->
            % If there are pending commits, then use those for the initial
            % heartbeat. There is a potential risk that the log may reject
            % these initial commits; leaving the leader with no log entry
            % in the current term; however, this should be a rare occurrence.
            State3;
        false ->
            % Otherwise, we should explicitly add a `noop` so that there is
            % something to establish quorum on.
            {LogEntry, NewState3} = make_log_entry({make_ref(), noop}, State3),
            {ok, NewView} = wa_raft_log:append(View, [LogEntry]),
            NewState3#raft_state{log_view = NewView}
    end,

    % Perform initial heartbeat and log entry resolution
    State5 = leader_commit_and_replicate(State4),
    {keep_state, State5, ?HEARTBEAT_TIMEOUT(State5)};

%% [Internal] Advance to newer term when requested
leader(
    internal,
    ?ADVANCE_TERM(NewTerm),
    #raft_state{table = Table, current_term = CurrentTerm} = State0
) when NewTerm > CurrentTerm ->
    ?RAFT_COUNT(Table, 'leader.advance_term'),
    ?SERVER_LOG_NOTICE(State0, "advancing to new term ~0p.", [NewTerm]),
    State1 = advance_term(?FUNCTION_NAME, NewTerm, undefined, State0),
    {next_state, follower_or_witness(State1), State1};

%% [Protocol] Parse any RPCs in network formats
leader(Type, Event, #raft_state{} = State) when is_tuple(Event), element(1, Event) =:= rpc ->
    handle_rpc(Type, Event, ?FUNCTION_NAME, State);

%% [AppendEntries RPC] Leaders should not act upon any incoming heartbeats (5.1, 5.2)
leader(_, ?REMOTE(_, ?APPEND_ENTRIES(_, _, _, _, _, _)), #raft_state{}) ->
    keep_state_and_data;

%% [Leader] Handle AppendEntries RPC responses (5.2, 5.3, 7).
%% Handle normal-case successes
leader(
    cast,
    ?REMOTE(
        ?IDENTITY_REQUIRES_MIGRATION(_, FollowerId) = Sender,
        ?APPEND_ENTRIES_RESPONSE(_, true, FollowerMatchIndex, FollowerLastAppliedIndex, LeaderMTimeMs)
    ),
    #raft_state{
        table = Table,
        commit_index = CommitIndex,
        next_indices = NextIndices,
        match_indices = MatchIndices,
        last_applied_indices = LastAppliedIndices,
        first_current_term_log_index = TermStartIndex
    } = State0
) ->
    StartT = erlang:monotonic_time(microsecond),
    ?SERVER_LOG_DEBUG(State0, "at commit index ~0p completed append to ~0p whose log now matches up to ~0p.",
        [CommitIndex, Sender, FollowerMatchIndex]),
    State1 = update_heartbeat_reply_ts(FollowerId, LeaderMTimeMs, State0),

    NextIndex = maps:get(FollowerId, NextIndices, TermStartIndex),
    NewMatchIndices = MatchIndices#{FollowerId => FollowerMatchIndex},
    NewNextIndices = NextIndices#{FollowerId => max(NextIndex, FollowerMatchIndex + 1)},
    NewLastAppliedIndices = case FollowerLastAppliedIndex of
        undefined -> LastAppliedIndices;
        _ -> LastAppliedIndices#{FollowerId => FollowerLastAppliedIndex}
    end,

    State2 = State1#raft_state{
        next_indices = NewNextIndices,
        match_indices = NewMatchIndices,
        last_applied_indices = NewLastAppliedIndices
    },
    State3 = leader_advance_commit_index(State2),
    State4 = leader_apply_log(State3),
    ?RAFT_GATHER(Table, 'leader.apply.func', erlang:monotonic_time(microsecond) - StartT),
    leader_maybe_heartbeat(State4);

%% and failures.
leader(
    cast,
    ?REMOTE(
        ?IDENTITY_REQUIRES_MIGRATION(_, FollowerId) = Sender,
        ?APPEND_ENTRIES_RESPONSE(_, false, FollowerEndIndex, FollowerLastAppliedIndex, LeaderMTimeMs)
    ),
    #raft_state{
        table = Table,
        commit_index = CommitIndex,
        next_indices = NextIndices,
        last_applied_indices = LastAppliedIndices
    } = State0
) ->
    ?RAFT_COUNT(Table, 'leader.append.failure'),
    ?SERVER_LOG_DEBUG(State0, "at commit index ~0p failed append to ~0p whose log now ends at ~0p.",
        [CommitIndex, Sender, FollowerEndIndex]),
    State1 = update_heartbeat_reply_ts(FollowerId, LeaderMTimeMs, State0),

    % Check to see if we should request a snapshot due to this failure
    leader_maybe_request_snapshot(FollowerId, FollowerEndIndex, FollowerLastAppliedIndex, State1),

    % We must trust the follower's last log index here because the follower may have
    % applied a snapshot since the last successful heartbeat. In such case, we need
    % to fast-forward the follower's next index so that we resume replication at the
    % point after the snapshot.
    NewNextIndices = NextIndices#{FollowerId => FollowerEndIndex + 1},
    NewLastAppliedIndices = case FollowerLastAppliedIndex of
        undefined -> LastAppliedIndices;
        _ -> LastAppliedIndices#{FollowerId => FollowerLastAppliedIndex}
    end,

    State2 = State1#raft_state{
        next_indices = NewNextIndices,
        last_applied_indices = NewLastAppliedIndices
    },
    State3 = leader_apply_log(State2),
    leader_maybe_heartbeat(State3);

%% [RequestPreVote RPC] Respond to pre-vote
leader(_, ?REMOTE(Candidate, ?REQUEST_PRE_VOTE(Ref)), #raft_state{} = Data) ->
    handle_request_pre_vote(Candidate, Ref, Data);

%% [PreVote RPC] Pre-votes are only useful to candidates
leader(_, ?REMOTE(_, ?PRE_VOTE(_, _, _, _)), #raft_state{}) ->
    keep_state_and_data;

%% [RequestVote RPC] Reject any vote requests as leadership is already established (5.1, 5.2)
leader(_, ?REMOTE(Sender, ?REQUEST_VOTE(_, _, _, CandidateMTimeMs)), #raft_state{} = Data) ->
    send_rpc(Sender, ?VOTE(false, CandidateMTimeMs), Data),
    keep_state_and_data;

%% [Vote RPC] Votes are only useful to candidates
leader(_, ?REMOTE(_, ?VOTE(_, _)), #raft_state{}) ->
    keep_state_and_data;

%% [Handover][Handover RPC] We are already leader so ignore any handover requests.
leader(_, ?REMOTE(Sender, ?HANDOVER(Reference, _, _, _, _)), #raft_state{} = State) ->
    send_rpc(Sender, ?HANDOVER_FAILED(Reference), State),
    keep_state_and_data;

%% [Handover][HandoverFailed RPC] Our handover failed, so clear the handover status.
leader(
    _,
    ?REMOTE(?IDENTITY_REQUIRES_MIGRATION(_, NodeId) = Sender, ?HANDOVER_FAILED(Reference)),
    #raft_state{
        handover = {NodeId, Reference, _}
    } = State
) ->
    ?SERVER_LOG_NOTICE(State, "resuming normal operations after failed handover to ~0p.", [Sender]),
    %% `HANDOVER_FAILED` is only sent by a target that rejected the RPC
    %% without soliciting any votes, so pre-handover in-flight heartbeat
    %% ACKs remain valid evidence of quorum health and the lease can
    %% re-arm as soon as the next `update_quorum_ts` completes.
    {keep_state, State#raft_state{handover = undefined, handover_lease_state = unaffected}};

%% [Handover][HandoverFailed RPC] Got a handover failed with an unknown ID. Ignore.
leader(_, ?REMOTE(_, ?HANDOVER_FAILED(_)), #raft_state{}) ->
    keep_state_and_data;

%% [Timeout] Suspend periodic heartbeat to followers while handover is active
leader(state_timeout = Type, Event, #raft_state{handover = {Peer, _, Timeout}} = State) ->
    LocalMTimeMs = erlang:monotonic_time(millisecond),
    case LocalMTimeMs > Timeout of
        true ->
            ?SERVER_LOG_NOTICE(State, "handover to ~0p times out.", [Peer]),
            %% Timestamped in-flight replies must not reconfirm a lease unless
            %% their requests originated after the timeout was observed.
            EpochTs = case State#raft_state.quorum_epoch_ts of
                undefined -> LocalMTimeMs;
                PreviousEpoch -> max(PreviousEpoch, LocalMTimeMs)
            end,
            {keep_state, State#raft_state{
                handover = undefined,
                handover_lease_state = pending_reconfirmation,
                quorum_epoch_ts = EpochTs,
                heartbeat_reply_ts = #{}
            }, {next_event, Type, Event}};
        false ->
            update_status(?FUNCTION_NAME, State),
            {keep_state_and_data, ?HEARTBEAT_TIMEOUT(State)}
    end;

%% [Timeout] Periodic heartbeat to followers
leader(state_timeout, _, #raft_state{} = State) ->
    leader_heartbeat(State);

%% [Commit]
%%   If a handover is in progress, reject the commit immediately with a
%%   notify_redirect error so the client can redirect to the new leader.
%%   Otherwise, add the commit to the pending list and append if enough
%%   have accumulated.
leader(
    cast,
    ?COMMIT_COMMAND(From, _Op, Priority),
    #raft_state{
        table = Table,
        queues = Queues,
        handover = {Peer, _, _}
    } = _State
) ->
    ?RAFT_COUNT(Table, 'commit.rejected.handover'),
    wa_raft_queue:commit_cancelled(Queues, From, {error, {notify_redirect, Peer}}, Priority),
    keep_state_and_data;
leader(
    cast,
    ?COMMIT_COMMAND(From, Op, Priority),
    #raft_state{table = Table} = State
) ->
    % No size limit is imposed here as the pending queue cannot grow larger
    % than the limit on the number of pending commits.
    ?RAFT_COUNT(Table, {'commit', Priority}),
    leader_batch_or_heartbeat(add_pending(From, Op, Priority, State));

%% [Strong Read]
%%   If a handover is in progress, reject the read immediately with a
%%   notify_redirect error so the client can redirect to the new leader.
leader(
    cast,
    ?READ_COMMAND(From, _, _),
    #raft_state{
        table = Table,
        queues = Queues,
        handover = {Peer, _, _}
    } = _State
) ->
    ?RAFT_COUNT(Table, 'read.rejected.handover'),
    wa_raft_queue:fulfill_incomplete_read(Queues, From, {error, {notify_redirect, Peer}}),
    keep_state_and_data;
leader(
    cast,
    ?READ_COMMAND(From, Command, MinIndex),
    #raft_state{
        self = Self,
        table = Table,
        queues = Queues,
        storage = Storage,
        commit_index = CommitIndex,
        last_applied = LastApplied,
        pending_high = PendingHigh,
        pending_low = PendingLow,
        first_current_term_log_index = FirstLogIndex
    } = State
) ->
    % The index that this read command is effective at must be at least the leader's effective
    % commit index (the latest commit index in the current term). Allow clients to request any
    % later effective index. No protection is provided against indices that may not actually be
    % present in the cluster.
    MinReadIndex = max(CommitIndex, FirstLogIndex),
    ReadIndex = case MinIndex of
        undefined -> MinReadIndex;
        _ -> max(MinIndex, MinReadIndex)
    end,
    case is_single_member(Self, config(State)) of
        % If we are a single node cluster and we are fully-applied, then immediately dispatch.
        true when PendingHigh =:= [], PendingLow =:= [], ReadIndex =< LastApplied ->
            wa_raft_queue:fulfill_immediate_read(Queues, Storage, From, Command),
            {keep_state, State};
        _ ->
            case try_lease_read(ReadIndex, State) of
                hit ->
                    ?RAFT_COUNT(Table, 'leader.read.lease.hit'),
                    wa_raft_queue:fulfill_immediate_read(Queues, Storage, From, Command),
                    {keep_state, State};
                {miss, Reason} ->
                    ?RAFT_COUNT(Table, {'leader.read.lease.miss', Reason}),
                    ok = wa_raft_queue:submit_read(Queues, ReadIndex, From, Command),
                    % Regardless of whether or not the read index is an existing log entry, indicate that
                    % a read is pending as the leader must establish a new quorum to be able to serve the
                    % read request. It's possible that a previous dispatch to storage can cause this read
                    % to be served earlier than any round of heartbeats caused by the following pending
                    % entry, but as long as the actual storage state has reached the effective index, then
                    % the read will still be sequentially consistent.
                    leader_batch_or_heartbeat(State#raft_state{pending_reads = State#raft_state.pending_reads + 1})
            end
    end;

%% [Resign] Leader resigns by switching to follower state.
leader({call, From}, ?RESIGN_COMMAND, #raft_state{} = State) ->
    ?SERVER_LOG_NOTICE(State, "resigns.", []),
    {next_state, follower_or_witness(State), State, {reply, From, ok}};

%% [Adjust Membership] Leader attempts to commit a single-node membership change.
leader(Type, ?ADJUST_CONFIG_COMMAND(From, Action, Index), #raft_state{queues = Queues} = State0) ->
    maybe
        ok ?= leader_config_change_allowed(Index, State0),
        {ok, NewConfig} ?= leader_adjust_config(Action, State0),
        % With all checks completed, we can now attempt to append the new
        % configuration to the log. If successful, a round of heartbeats is
        % immediately started to replicate the change as soon as possible.
        {ok, #raft_log_pos{index = NewConfigIndex} = NewConfigPosition, State1} ?=
            leader_change_config(NewConfig, From, State0),

        ?SERVER_LOG_NOTICE(
            State1,
            "is attempting to change configuration from ~0p to ~0p at ~0p.",
            [config(State0), NewConfig, NewConfigIndex]
        ),
        State2 = leader_commit_and_replicate(State1),
        reply(Type, {ok, NewConfigPosition}),
        {keep_state, State2, ?HEARTBEAT_TIMEOUT(State2)}
    else
        {error, Reason} ->
            ?SERVER_LOG_NOTICE(
                State0,
                "failed to apply action ~0p to current configuration ~0p due to ~0P.",
                [Action, config(State0), Reason, 20]
            ),
            From =/= undefined andalso
                wa_raft_queue:commit_completed(Queues, From, {error, Reason}, high),
            reply(Type, {error, Reason}),
            keep_state_and_data
    end;

%% [Handover Candidates] Return list of handover candidates (peers that are not lagging too much)
leader({call, From}, ?HANDOVER_CANDIDATES_COMMAND, #raft_state{} = State) ->
    {keep_state_and_data, {reply, From, {ok, get_handover_candidates(State)}}};

%% [Is Peer Ready] Check if participant is caught up
leader({call, From}, ?IS_PEER_READY_COMMAND(Peer), #raft_state{} = State) ->
    Config = config(State),
    IsParticipant = lists:member(Peer, config_participants(Config)),
    IsReady = is_eligible_for_handover(Peer, State),
    Result =
        if
            not IsParticipant -> {error, not_a_participant};
            not IsReady -> {error, not_ready};
            true -> ok
        end,
    {keep_state_and_data, {reply, From, Result}};

%% [Handover] Keep the legacy payload for rolling compatibility with non-forced callers.
leader(Type, ?HANDOVER_COMMAND(Peer), #raft_state{} = State) when is_atom(Peer) ->
    leader(Type, ?HANDOVER_COMMAND(Peer, false), State);

%% [Handover] Select a candidate when no peer is specified.
leader(Type, ?HANDOVER_COMMAND(undefined, Force), #raft_state{} = State) ->
    case get_handover_candidate(Force, State) of
        {error, no_valid_peer} = Error ->
            ?SERVER_LOG_NOTICE(State, "has no valid peer to handover to.", []),
            reply(Type, Error),
            keep_state_and_data;
        {ok, Peer} ->
            leader(Type, ?HANDOVER_COMMAND(Peer, Force), State)
    end;

%% [Handover] Handover to self results in no-op
leader(Type, ?HANDOVER_COMMAND(Peer, _Force), #raft_state{} = State) when Peer =:= node() ->
    ?SERVER_LOG_WARNING(State, "dropping handover to self.", []),
    reply(Type, {ok, Peer}),
    {keep_state, State};

%% [Handover] Attempt to start a handover to the specified peer
leader(
    Type,
    ?HANDOVER_COMMAND(Peer, Force),
    #raft_state{
        application = App,
        table = Table,
        name = Name,
        log_view = View,
        match_indices = MatchIndices,
        handover = undefined
    } = State0
) ->
    % TODO T246543673 For the time being, assume that all members of the
    %                 cluster use the same server name.
    case is_member({Name, Peer}, config(State0)) of
        false ->
            ?SERVER_LOG_WARNING(State0, "dropping handover to unknown peer ~0p.", [Peer]),
            reply(Type, {error, invalid_peer}),
            keep_state_and_data;
        true ->
            PeerMatchIndex = maps:get(Peer, MatchIndices, 0),
            FirstIndex = wa_raft_log:first_index(View),
            PeerSendIndex = max(PeerMatchIndex + 1, FirstIndex + 1),
            LastIndex = wa_raft_log:last_index(View),
            ConfiguredMaxEntries = ?RAFT_HANDOVER_MAX_ENTRIES(App, Table),
            MaxHandoverEntries = case Force of
                true -> max(LastIndex - PeerSendIndex + 1, 1);
                false -> ConfiguredMaxEntries
            end,
            MaxHandoverBytes = ?RAFT_HANDOVER_MAX_BYTES(App, Table),

            case Force orelse LastIndex - PeerSendIndex =< ConfiguredMaxEntries of
                true ->
                    ?RAFT_COUNT(Table, 'leader.handover'),
                    ?SERVER_LOG_NOTICE(State0, "starting handover to ~p.", [Peer]),

                    PrevLogIndex = PeerSendIndex - 1,
                    {ok, PrevLogTerm} = wa_raft_log:term(View, PrevLogIndex),
                    {ok, LogEntries} = wa_raft_log:entries(View, PeerSendIndex, MaxHandoverEntries, MaxHandoverBytes),

                    % The request to load the log may fail to load all required log entries
                    % if we hit the byte size limit. Ensure that we have loaded all required
                    % log entries before initiating a handover.
                    case PrevLogIndex + length(LogEntries) of
                        LastIndex ->
                            Ref = make_ref(),
                            Timeout = erlang:monotonic_time(millisecond) + ?RAFT_HANDOVER_TIMEOUT(App, Table),
                            State1 = State0#raft_state{
                                handover = {Peer, Ref, Timeout},
                                handover_lease_state = in_progress
                            },
                            case send_rpc(
                                ?IDENTITY_REQUIRES_MIGRATION(Name, Peer),
                                case ?RAFT_LEADER_READ_LEASE_MS(App, Table) > 0 of
                                    true -> ?HANDOVER(Ref, PrevLogIndex, PrevLogTerm, LogEntries, true);
                                    false -> ?HANDOVER(Ref, PrevLogIndex, PrevLogTerm, LogEntries)
                                end,
                                State1
                            ) of
                                ok ->
                                    reply(Type, {ok, Peer}),
                                    {keep_state, State1};
                                {error, Reason} ->
                                    ?RAFT_COUNT(Table, 'leader.handover.send_failed'),
                                    ?SERVER_LOG_WARNING(State0, "failed to send handover RPC to ~0p due to ~0P.", [Peer, Reason, 20]),
                                    reply(Type, {error, {send_failed, Reason}}),
                                    keep_state_and_data
                            end;
                        _ ->
                            ?RAFT_COUNT(Table, 'leader.handover.oversize'),
                            ?SERVER_LOG_WARNING(State0, "handover to peer ~0p would require an oversized RPC.", [Peer]),
                            reply(Type, {error, oversize}),
                            keep_state_and_data
                    end;
                false ->
                    ?RAFT_COUNT(Table, 'leader.handover.peer_lagging'),
                    ?SERVER_LOG_WARNING(State0, "determines that peer ~0p is not eligible for handover because it is ~0p entries behind.",
                        [Peer, LastIndex - PeerSendIndex]),
                    reply(Type, {error, peer_lagging}),
                    keep_state_and_data
            end
    end;

%% [Handover] Reject starting a handover when a handover is still in progress
leader({call, From}, ?HANDOVER_COMMAND(Peer, _Force), #raft_state{handover = {Node, _, _}} = State) ->
    ?SERVER_LOG_WARNING(State, "rejecting duplicate handover to ~0p with running handover to ~0p.", [Peer, Node]),
    {keep_state_and_data, {reply, From, {error, duplicate}}};

%% [Command] Defer to common handling for generic RAFT server commands
leader(Type, ?RAFT_COMMAND(_, _) = Event, #raft_state{} = State) ->
    command(?FUNCTION_NAME, Type, Event, State);

%% [Fallback] Report unhandled events
leader(Type, Event, #raft_state{} = State) ->
    ?SERVER_LOG_WARNING(State, "did not know how to handle ~0p event ~0P", [Type, Event, 20]),
    keep_state_and_data.

%%------------------------------------------------------------------------------
%% RAFT Server - State Machine Implementation - Follower State
%%------------------------------------------------------------------------------
%% In a RAFT cluster, a follower is a replica that is receiving replicated log
%% entries from the leader of a RAFT term. The follower participates in quorum
%% decisions about log entries received from the leader by appending those log
%% entries to its own local copy of the RAFT log.
%%------------------------------------------------------------------------------

-spec follower
    (
        Type :: enter,
        LastState :: state(),
        Data :: #raft_state{}
    ) -> gen_statem:state_enter_result(state(), #raft_state{});
    (
        Type :: gen_statem:event_type(),
        Event :: event(),
        Data :: #raft_state{}
    ) -> gen_statem:event_handler_result(state(), #raft_state{}).

follower(enter, LastState, #raft_state{table = Table} = State) ->
    ?RAFT_COUNT(Table, 'follower.enter'),
    ?FUNCTION_NAME =/= LastState andalso
        ?SERVER_LOG_NOTICE(State, "becomes follower from state ~0p.", [LastState]),
    {keep_state, enter_state(?FUNCTION_NAME, State), ?ELECTION_TIMEOUT(State)};

%% [Internal] Advance to newer term when requested
follower(internal, ?ADVANCE_TERM(NewTerm), #raft_state{table = Table, current_term = CurrentTerm} = State) when NewTerm > CurrentTerm ->
    ?RAFT_COUNT(Table, 'follower.advance_term'),
    ?SERVER_LOG_NOTICE(State, "advancing to new term ~0p.", [NewTerm]),
    {repeat_state, advance_term(?FUNCTION_NAME, NewTerm, undefined, State)};

%% [Protocol] Parse any RPCs in network formats
follower(Type, Event, #raft_state{} = State) when is_tuple(Event), element(1, Event) =:= rpc ->
    handle_rpc(Type, Event, ?FUNCTION_NAME, State);

%% [AppendEntries RPC] Handle incoming heartbeats (5.2, 5.3)
follower(
    _,
    ?REMOTE(Leader, ?APPEND_ENTRIES(PrevLogIndex, PrevLogTerm, Entries, CommitIndex, TrimIndex, LeaderMTimeMs)),
    #raft_state{} = State
) ->
    handle_heartbeat(?FUNCTION_NAME, Leader, PrevLogIndex, PrevLogTerm, Entries, CommitIndex, TrimIndex, LeaderMTimeMs,
        State#raft_state{handover_wait = undefined});

%% [AppendEntriesResponse RPC] Followers should not act upon any incoming heartbeat responses (5.2)
follower(_, ?REMOTE(_, ?APPEND_ENTRIES_RESPONSE(_, _, _, _, _)), #raft_state{}) ->
    keep_state_and_data;

%% [RequestPreVote RPC] Respond to pre-vote
follower(_, ?REMOTE(Candidate, ?REQUEST_PRE_VOTE(Ref)), #raft_state{} = Data) ->
    handle_request_pre_vote(Candidate, Ref, Data);

%% [PreVote RPC] Pre-votes are only useful to candidates
follower(_, ?REMOTE(_, ?PRE_VOTE(_, _, _, _)), #raft_state{}) ->
    keep_state_and_data;

%% [RequestVote RPC] Handle incoming vote requests (5.2)
follower(_, ?REMOTE(Candidate, ?REQUEST_VOTE(_, CandidateIndex, CandidateTerm, CandidateMTimeMs)), #raft_state{} = State) ->
    handle_request_vote(?FUNCTION_NAME, Candidate, CandidateIndex, CandidateTerm, CandidateMTimeMs, State);

%% [Vote RPC] Votes are only useful to candidates
follower(_, ?REMOTE(_, ?VOTE(_, _)), #raft_state{}) ->
    keep_state_and_data;

%% [Handover][Handover RPC] The leader is requesting this follower to take over leadership in a new term
follower(
    _,
    ?REMOTE(
        Sender,
        ?HANDOVER(Ref, PrevLogIndex, PrevLogTerm, LogEntries, LeaseEnabled)
    ),
    #raft_state{
        application = App,
        table = Table,
        leader = Sender
    } = State0
) ->
    ?RAFT_COUNT(Table, 'follower.handover'),
    ?SERVER_LOG_NOTICE(State0, "evaluating handover RPC from ~0p.", [Sender]),
    case ?RAFT_LEADER_ELIGIBLE(App) andalso ?RAFT_ELECTION_WEIGHT(App) =/= 0 of
        true ->
            case append_entries(?FUNCTION_NAME, PrevLogIndex, PrevLogTerm, LogEntries, length(LogEntries), State0) of
                {ok, true, _, State1} ->
                    case is_self_witness(State1) of
                        false ->
                            case LeaseEnabled of
                                true ->
                                    NewTerm = State1#raft_state.current_term + 1,
                                    State2 = advance_term(follower, NewTerm, node(), State1),
                                    State3 = State2#raft_state{handover_wait = Ref},
                                    ?SERVER_LOG_NOTICE(State3, "waiting for handover initiator ~0p to acknowledge term ~0p.", [Sender, NewTerm]),
                                    send_rpc(Sender, ?HANDOVER_PROCEEDING(Ref), State3),
                                    {keep_state, State3, {state_timeout, ?RAFT_HANDOVER_TIMEOUT(App, Table), handover_proceeding}};
                                false ->
                                    ?SERVER_LOG_NOTICE(State1, "immediately starting new election due to append success during handover RPC.", []),
                                    {next_state, candidate, State1#raft_state{next_election_type = force}}
                            end;
                        true ->
                            ?SERVER_LOG_NOTICE(State1, "failing handover as a witness after handover append.", []),
                            send_rpc(Sender, ?HANDOVER_FAILED(Ref), State1),
                            {next_state, witness, State1}
                    end;
                {ok, false, _, State1} ->
                    ?RAFT_COUNT(Table, 'follower.handover.rejected'),
                    ?SERVER_LOG_WARNING(State1, "failing handover request because append was rejected.", []),
                    send_rpc(Sender, ?HANDOVER_FAILED(Ref), State1),
                    {keep_state, State1};
                {fatal, Reason} ->
                    ?RAFT_COUNT(Table, 'follower.handover.fatal'),
                    ?SERVER_LOG_WARNING(State0, "failing handover request because append was fatal due to ~0P.", [Reason, 30]),
                    send_rpc(Sender, ?HANDOVER_FAILED(Ref), State0),
                    {next_state, disabled, State0#raft_state{disable_reason = Reason}}
            end;
        false ->
            ?SERVER_LOG_NOTICE(State0, "not considering handover RPC due to being ineligible for leadership.", []),
            send_rpc(Sender, ?HANDOVER_FAILED(Ref), State0),
            {keep_state, State0}
    end;

%% [Handover] The recipient remains a follower until the initiator has stepped down.
follower(_, ?REMOTE(_, ?HANDOVER_PROCEEDING_RESPONSE(Ref)),
    #raft_state{handover_wait = Ref, current_term = Term, application = App} = State) when is_reference(Ref) ->
    case ?RAFT_LEADER_ELIGIBLE(App) andalso ?RAFT_ELECTION_WEIGHT(App) =/= 0 of
        true ->
            ?SERVER_LOG_NOTICE(State, "handover initiator acknowledged term ~0p; starting force election.", [Term]),
            {next_state, candidate, State#raft_state{handover_wait = undefined, next_election_type = handover}};
        false ->
            {keep_state, State#raft_state{handover_wait = undefined}, ?ELECTION_TIMEOUT(State)}
    end;
follower(_, ?REMOTE(_, ?HANDOVER_PROCEEDING_RESPONSE(_)), _) ->
    keep_state_and_data;
follower(state_timeout, handover_proceeding, #raft_state{handover_wait = Ref} = State) when is_reference(Ref) ->
    ?SERVER_LOG_NOTICE(State, "handover acknowledgment timed out; abandoning force election.", []),
    {keep_state, State#raft_state{handover_wait = undefined}, ?ELECTION_TIMEOUT(State)};

%% [Handover][HandoverFailed RPC] Followers should not act upon any incoming failed handover
follower(_, ?REMOTE(_, ?HANDOVER_FAILED(_)), #raft_state{}) ->
    keep_state_and_data;

%% [Follower] handle timeout
%% follower doesn't receive any heartbeat. starting a new election
follower(state_timeout, _, #raft_state{
        table = Table,
        leader = Leader,
        log_view = View,
        leader_commit_index_ts = LeaderCommitIndexTs
    } = State
) ->
    ?RAFT_COUNT(Table, 'follower.timeout'),
    case candidate_eligible(State) of
        true ->
            WaitingMs = case LeaderCommitIndexTs of
                undefined -> undefined;
                _         -> erlang:monotonic_time(millisecond) - LeaderCommitIndexTs
            end,
            ?SERVER_LOG_NOTICE(
                State,
                "times out and starts election at ~0p after waiting for leader ~0p for ~0p ms.",
                [wa_raft_log:last_index(View), identity_to_server(Leader), WaitingMs]
            ),
            {next_state, candidate, State};
        false ->
            ?SERVER_LOG_NOTICE(State, "is not starting an election due to ineligibility, zero election weight, or active normal-election protection.", []),
            {repeat_state, State}
    end;

%% [Command] Defer to common handling for generic RAFT server commands
follower(Type, ?RAFT_COMMAND(_, _) = Event, #raft_state{} = State) ->
    command(?FUNCTION_NAME, Type, Event, State);

%% [Fallback] Report unhandled events
follower(Type, Event, #raft_state{} = State) ->
    ?SERVER_LOG_WARNING(State, "did not know how to handle ~0p event ~0P", [Type, Event, 20]),
    keep_state_and_data.

%%------------------------------------------------------------------------------
%% RAFT Server - State Machine Implementation - Candidate State
%%------------------------------------------------------------------------------
%% In a RAFT cluster, a candidate is a replica that is attempting to become the
%% leader of a RAFT term. It is waiting for responses from the other members of
%% the RAFT cluster to determine if it has received enough votes to assume the
%% leadership of the RAFT term.
%%------------------------------------------------------------------------------

-spec candidate
    (
        Type :: enter,
        LastState :: state(),
        Data :: #raft_state{}
    ) -> gen_statem:state_enter_result(state(), #raft_state{});
    (
        Type :: gen_statem:event_type(),
        Event :: event(),
        Data :: #raft_state{}
    ) -> gen_statem:event_handler_result(state(), #raft_state{}).

%% Acknowledged handovers have already advanced and voted in this term.
candidate(enter, LastState, #raft_state{next_election_type = handover, table = Table} = State0) ->
    ?RAFT_COUNT(Table, 'candidate.enter'),
    ?RAFT_COUNT(Table, 'leader.election_started'),
    ?SERVER_LOG_NOTICE(State0, "becomes candidate from state ~0p for acknowledged handover.", [LastState]),
    State1 = enter_state(candidate, State0#raft_state{next_election_type = normal}),
    candidate_request_votes(force, State1);
%% [Enter] Node starts a new election upon entering the candidate state.
candidate(
    enter,
    LastState,
    #raft_state{
        application = App,
        table = Table,
        self = Self,
        next_election_type = ElectionType
    } = State0
) when ElectionType =:= normal; ElectionType =:= force; ElectionType =:= allowed ->
    ?RAFT_COUNT(Table, 'leader.election_started'),
    ?RAFT_COUNT(Table, 'candidate.enter'),
    ?FUNCTION_NAME =/= LastState andalso
        ?SERVER_LOG_NOTICE(State0, "becomes candidate from state ~0p.", [LastState]),

    State1 = enter_state(?FUNCTION_NAME, State0#raft_state{next_election_type = normal}),

    LocalMTimeMs = erlang:monotonic_time(millisecond),
    % A sole member has no peers to answer a pre-vote.
    PreVote =
        ElectionType =:= normal andalso
            not is_single_member(Self, config(State1)) andalso
            ?RAFT_ELECTION_PRE_VOTE(App, Table),
    case {election_allowed(LocalMTimeMs, ElectionType, State1), PreVote} of
        {false, _} ->
            {keep_state, State1, ?ELECTION_TIMEOUT(State1)};
        {true, true} ->
            ?SERVER_LOG_NOTICE(State1, "advances to new term and starts pre-vote.", []),

            % When pre-vote is enabled, a round of pre-votes must first be issued
            % before the term can be advanced.
            Ref = make_ref(),
            State2 = State1#raft_state{
                pre_vote_ref = Ref,
                pre_votes = #{node() => true}
            },

            % Request a pre-vote from all peers.
            send_rpc_to_all_members(?REQUEST_PRE_VOTE(Ref), State2),

            {keep_state, State2, ?ELECTION_TIMEOUT(State2)};
        {true, false} ->
            % Otherwise, immediately start the election.
            candidate_start_election(ElectionType, State1)
    end;

%% [Internal] Advance to newer term when requested
candidate(
    internal,
    ?ADVANCE_TERM(NewTerm),
    #raft_state{
        table = Table,
        current_term = CurrentTerm
    } = State
) when NewTerm > CurrentTerm ->
    ?RAFT_COUNT(Table, 'candidate.advance_term'),
    ?SERVER_LOG_NOTICE(State, "advancing to new term ~0p.", [NewTerm]),
    State1 = advance_term(?FUNCTION_NAME, NewTerm, undefined, State),
    {next_state, follower_or_witness(State1), State1};

%% [Protocol] Parse any RPCs in network formats
candidate(Type, Event, #raft_state{} = State) when is_tuple(Event), element(1, Event) =:= rpc ->
    handle_rpc(Type, Event, ?FUNCTION_NAME, State);

%% [AppendEntries RPC] Switch to follower because current term now has a leader (5.2, 5.3)
candidate(Type, ?REMOTE(Sender, ?APPEND_ENTRIES(_, _, _, _, _, _)) = Event, #raft_state{} = State) ->
    ?SERVER_LOG_NOTICE(State, "switching to follower after receiving heartbeat from ~0p.", [Sender]),
    {next_state, follower_or_witness(State), State, {next_event, Type, Event}};

%% [RequestPreVote RPC] Respond to pre-vote
candidate(_, ?REMOTE(Candidate, ?REQUEST_PRE_VOTE(Ref)), #raft_state{} = Data) ->
    handle_request_pre_vote(Candidate, Ref, Data);

%% [PreVote RPC] Check if a full pre-vote quorum is established and if so, proceed with election (9.6)
candidate(
    _,
    ?REMOTE(?IDENTITY_REQUIRES_MIGRATION(_, PeerId), ?PRE_VOTE(Ref, Vote, PeerLastIndex, PeerLastTerm)),
    #raft_state{
        table = Table,
        state_start_ts = StateStart,
        log_view = View,
        pre_vote_ref = Ref,
        pre_votes = PreVotes
    } = Data
) ->
    LocalMTimeMs = erlang:monotonic_time(millisecond),
    LastIndex = wa_raft_log:last_index(View),
    {ok, LastTerm} = wa_raft_log:term(View, LastIndex),
    Result = Vote andalso {LastTerm, LastIndex} >= {PeerLastTerm, PeerLastIndex},
    NewPreVotes = PreVotes#{PeerId => Result},
    NewData = Data#raft_state{pre_votes = NewPreVotes},
    case find_member_majority(NewPreVotes, config(NewData)) of
        {found, Outcome} ->
            % If a majority is found, then the pre-vote round is over, either accepted or rejected.
            Duration = LocalMTimeMs - StateStart,
            case Outcome of
                true ->
                    case election_allowed(LocalMTimeMs, normal, NewData) of
                        true ->
                            Support = [Peer || Peer := true <- NewPreVotes],
                            ?SERVER_LOG_NOTICE(
                                NewData,
                                "is proceeding to election after ~0p ms with pre-votes from ~0p.",
                                [Duration, Support]
                            ),
                            ?RAFT_COUNT(Table, 'candidate.pre_vote.passed'),
                            candidate_start_election(normal, NewData);
                        false ->
                            ?SERVER_LOG_NOTICE(
                                NewData,
                                "passed pre-vote after ~0p ms but is deferring election while normal-election protection is active.",
                                [Duration]
                            ),
                            ?RAFT_COUNT(Table, 'candidate.pre_vote.election_guarded'),
                            {keep_state, NewData, ?ELECTION_TIMEOUT(NewData)}
                    end;
                false ->
                    Opposition = [Peer || Peer := false <- NewPreVotes],
                    ?SERVER_LOG_NOTICE(
                        NewData,
                        "has failed pre-vote after ~0p ms with opposition from ~0p.",
                        [Duration, Opposition]
                    ),
                    ?RAFT_COUNT(Table, 'candidate.pre_vote.failed'),
                    {next_state, follower_or_witness(NewData), NewData}
            end;
        none ->
            {keep_state, NewData}
    end;

%% [PreVote RPC] Ignore pre-votes from other rounds
candidate(_, ?REMOTE(_, ?PRE_VOTE(_, _, _, _)), #raft_state{}) ->
    keep_state_and_data;

%% [RequestVote RPC] Candidates should reject incoming vote requests as they always vote for themselves (5.2)
candidate(_, ?REMOTE(Sender, ?REQUEST_VOTE(_, _, _, CandidateMTimeMs)), #raft_state{} = Data) ->
    send_rpc(Sender, ?VOTE(false, CandidateMTimeMs), Data),
    keep_state_and_data;

%% [Vote RPC] Candidate receives a vote (5.2)
candidate(
    cast,
    ?REMOTE(?IDENTITY_REQUIRES_MIGRATION(_, Node), ?VOTE(Vote, CandidateMTimeMs)),
    #raft_state{
        table = Table,
        log_view = View,
        state_start_ts = StateStart,
        votes = Votes
    } = Data0
) ->
    NewVotes = Votes#{Node => Vote},
    Data1 = Data0#raft_state{votes = NewVotes},
    Data2 = update_heartbeat_reply_ts(Node, CandidateMTimeMs, Data1),
    case find_member_majority(NewVotes, config(Data2)) of
        {found, Outcome} ->
            % If a majority is found, then the election is over, either accepted or rejected.
            LocalMTimeMs = erlang:monotonic_time(millisecond),
            Duration = LocalMTimeMs - StateStart,
            LastIndex = wa_raft_log:last_index(View),
            {ok, LastTerm} = wa_raft_log:term(View, LastIndex),
            case Outcome of
                true ->
                    % If the bid for leadership is accepted, then transition to leader.
                    Support = [Peer || Peer := true <- NewVotes],
                    ?SERVER_LOG_NOTICE(
                        Data2,
                        "is becoming leader after ~0p ms with log at ~0p:~0p and votes from ~0p.",
                        [Duration, LastIndex, LastTerm, Support]
                    ),
                    ?RAFT_COUNT(Table, 'candidate.elected'),
                    ?RAFT_GATHER(Table, 'candidate.election.duration', Duration),
                    {next_state, leader, Data2};
                false ->
                    % If the bid for leadership is rejected, then transition to follower.
                    % This will reset the election timeout which will, in effect, make this
                    % peer less likely to be the first candidate of the next term.
                    Opposition = [Peer || Peer := false <- NewVotes],
                    ?SERVER_LOG_NOTICE(
                        Data2,
                        "has failed to be elected after ~0p ms with log at ~0p:~0p and opposition from ~0p.",
                        [Duration, LastIndex, LastTerm, Opposition]
                    ),
                    ?RAFT_COUNT(Table, 'candidate.rejected'),
                    ?RAFT_GATHER(Table, 'candidate.election.duration', Duration),
                    {next_state, follower_or_witness(Data2), Data2}
            end;
        none ->
            % If no majority is found, then continue waiting.
            {keep_state, Data2}
    end;

%% [Handover][Handover RPC] Switch to follower because current term now has a leader (5.2, 5.3)
candidate(Type, ?REMOTE(_, ?HANDOVER(_, _, _, _, _)) = Event, #raft_state{} = State) ->
    ?SERVER_LOG_NOTICE(State, "ends election to handle handover.", []),
    {next_state, follower_or_witness(State), State, {next_event, Type, Event}};

%% [Handover][HandoverFailed RPC] Candidates should not act upon any incoming failed handover
candidate(_, ?REMOTE(_, ?HANDOVER_FAILED(_)), #raft_state{}) ->
    keep_state_and_data;

%% [Candidate] Handle Election Timeout during pre-vote phase (9.6)
%% Candidate doesn't get enough pre-votes after a period of time, restart or fallback
%% to follower if the local replica is no longer eligible.
candidate(state_timeout, _, #raft_state{pre_vote_ref = PreVoteRef, pre_votes = PreVotes} = State) when PreVoteRef =/= undefined ->
    ?SERVER_LOG_NOTICE(
        State,
        "pre-vote timed out with support from ~0p and opposition from ~0p.",
        [[Node || Node := true <- PreVotes], [Node || Node := false <- PreVotes]]
    ),
    case candidate_eligible(State) of
        true -> {repeat_state, State};
        false -> {next_state, follower_or_witness(State), State}
    end;

%% [Candidate] Handle Election Timeout during normal election (5.2)
%% Candidate doesn't get enough votes after a period of time, restart election or fallback
%% to follower if the local replica is no longer eligible.
candidate(state_timeout, _, #raft_state{votes = Votes} = State) ->
    ?SERVER_LOG_NOTICE(
        State,
        "election timed out with votes from ~0p and opposition from ~0p.",
        [[Node || Node := true <- Votes], [Node || Node := false <- Votes]]
    ),
    case candidate_eligible(State) of
        true -> {repeat_state, State};
        false -> {next_state, follower_or_witness(State), State}
    end;

%% [Commit] Candidates may optimistically buffer any incoming commits pending election.
candidate(
    cast = Event,
    ?COMMIT_COMMAND(From, Op, Priority) = Command,
    #raft_state{application = App, table = Table} = State
) ->
    case ?RAFT_CANDIDATE_BUFFER_REQUESTS(App, Table) of
        true -> {keep_state, add_pending(From, Op, Priority, State)};
        false -> command(?FUNCTION_NAME, Event, Command, State)
    end;

%% [Strong Read] Candidates may optimistically submit reads to storage pending election.
%% The ReadIndex is set to one past the last log index which is the index that the
%% new term will start at if the candidate wins. This is safe because an election
%% failure will cancel all reads via cancel_pending/2.
candidate(
    cast = Event,
    ?READ_COMMAND(From, ReadCommand, MinIndex) = Command,
    #raft_state{application = App, table = Table, queues = Queues, log_view = View} = State
) ->
    case ?RAFT_CANDIDATE_BUFFER_REQUESTS(App, Table) of
        true ->
            MinReadIndex = wa_raft_log:last_index(View) + 1,
            ReadIndex = case MinIndex of
                undefined -> MinReadIndex;
                _ -> max(MinReadIndex, MinIndex)
            end,
            ok = wa_raft_queue:submit_read(Queues, ReadIndex, From, ReadCommand),
            {keep_state, State#raft_state{pending_reads = State#raft_state.pending_reads + 1}};
        false ->
            command(?FUNCTION_NAME, Event, Command, State)
    end;

%% [Command] Defer to common handling for generic RAFT server commands
candidate(Type, ?RAFT_COMMAND(_, _) = Event, #raft_state{} = State) ->
    command(?FUNCTION_NAME, Type, Event, State);

%% [Fallback] Report unhandled events
candidate(Type, Event, #raft_state{} = State) ->
    ?SERVER_LOG_WARNING(State, "did not know how to handle ~0p event ~0P.", [Type, Event, 20]),
    keep_state_and_data.

%%------------------------------------------------------------------------------
%% RAFT Server - State Machine Implementation - Disabled State
%%------------------------------------------------------------------------------
%% The disabled state is an extension to the RAFT protocol used to hold any
%% replicas of an FSM that have identified some deficiency or malfunction that
%% makes them unfit to either enforce any prior quorum decisions or properly
%% participate in future quorum decisions. Common reasons include the detection
%% of corruptions or inconsistencies within the FSM state or RAFT log. The reason
%% for which the replica was disabled is kept in persistent state so that the
%% replica will remain disabled even when restarted.
%%------------------------------------------------------------------------------

-spec disabled
    (
        Type :: enter,
        LastState :: state(),
        Data :: #raft_state{}
    ) -> gen_statem:state_enter_result(state(), #raft_state{});
    (
        Type :: gen_statem:event_type(),
        Event :: event(),
        Data :: #raft_state{}
    ) -> gen_statem:event_handler_result(state(), #raft_state{}).

disabled(enter, LastState, #raft_state{table = Table, disable_reason = DisableReason} = State0) ->
    ?RAFT_COUNT(Table, 'disabled.enter'),
    case LastState of
        ?FUNCTION_NAME ->
            {keep_state, enter_state(?FUNCTION_NAME, State0)};
        _ ->
            ?SERVER_LOG_NOTICE(State0, "becomes disabled from state ~0p with reason ~0p.", [LastState, DisableReason]),
            State1 = case DisableReason of
                undefined -> State0#raft_state{disable_reason = "No reason specified."};
                _         -> State0
            end,
            State2 = enter_state(?FUNCTION_NAME, State1),
            wa_raft_durable_state:store(State2),
            {keep_state, State2}
    end;

%% [Internal] Advance to newer term when requested
disabled(
    internal,
    ?ADVANCE_TERM(NewTerm),
    #raft_state{
        table = Table,
        current_term = CurrentTerm
    } = State
) when NewTerm > CurrentTerm ->
    ?RAFT_COUNT(Table, 'disabled.advance_term'),
    ?SERVER_LOG_NOTICE(State, "advancing to new term ~0p.", [NewTerm]),
    {repeat_state, advance_term(?FUNCTION_NAME, NewTerm, undefined, State)};

%% [Protocol] Parse any RPCs in network formats
disabled(Type, Event, #raft_state{} = State) when is_tuple(Event), element(1, Event) =:= rpc ->
    handle_rpc(Type, Event, ?FUNCTION_NAME, State);

%% [AppendEntries RPC] Disabled servers should not act upon any incoming heartbeats as they should
%%                     behave as if dead to the cluster
disabled(_, ?REMOTE(_, ?APPEND_ENTRIES(_, _, _, _, _, _)), #raft_state{}) ->
    keep_state_and_data;

%% [RequestPreVote RPC]
%% Disabled servers should not act upon any pre-vote requests as they should
%% be invisible to the rest of the cluster
disabled(_, ?REMOTE(_, ?REQUEST_PRE_VOTE(_)), #raft_state{}) ->
    keep_state_and_data;

%% [PreVote RPC] Pre-votes are only useful to candidates
disabled(_, ?REMOTE(_, ?PRE_VOTE(_, _, _, _)), #raft_state{}) ->
    keep_state_and_data;

%% [RequestVote RPC] Disabled servers should reject any vote requests as they should behave
%%                   as if dead to the cluster
disabled(_, ?REMOTE(Sender, ?REQUEST_VOTE(_, _, _, CandidateMTimeMs)), #raft_state{} = Data) ->
    send_rpc(Sender, ?VOTE(false, CandidateMTimeMs), Data),
    keep_state_and_data;

%% [Vote RPC] Votes are only useful to candidates
disabled(_, ?REMOTE(_, ?VOTE(_, _)), #raft_state{}) ->
    keep_state_and_data;

disabled({call, From}, ?TRIGGER_ELECTION_COMMAND(_), #raft_state{}) ->
    {keep_state_and_data, {reply, From, {error, invalid_state}}};

disabled({call, From}, ?PROMOTE_COMMAND(_, _), #raft_state{}) ->
    {keep_state_and_data, {reply, From, {error, invalid_state}}};

disabled({call, From}, ?ENABLE_COMMAND, #raft_state{} = State0) ->
    ?SERVER_LOG_NOTICE(State0, "re-enabling by request from ~0p by moving to stalled state.", [From]),
    State1 = State0#raft_state{disable_reason = undefined},
    wa_raft_durable_state:store(State1),
    {next_state, stalled, State1, {reply, From, ok}};

%% [Command] Defer to common handling for generic RAFT server commands
disabled(Type, ?RAFT_COMMAND(_, _) = Event, #raft_state{} = State) ->
    command(?FUNCTION_NAME, Type, Event, State);

%% [Fallback] Report unhandled events
disabled(Type, Event, #raft_state{} = State) ->
    ?SERVER_LOG_WARNING(State, "did not know how to handle ~0p event ~0P", [Type, Event, 20]),
    keep_state_and_data.

%%------------------------------------------------------------------------------
%% RAFT Server - State Machine Implementation - Witness State
%%------------------------------------------------------------------------------
%% The witness state is an extension to the RAFT protocol that identifies a
%% replica as a special "witness replica" that participates in quorum decisions
%% but does not retain a full copy of the actual underlying FSM. These replicas
%% can use significantly fewer system resources to operate; however, it is not
%% recommended for more than 25% of the replicas in a RAFT cluster to be
%% witness replicas, as having more than that number of witness replicas can
%% significantly reduce data durability in the face of unexpected replica loss.
%%------------------------------------------------------------------------------

-spec witness
    (
        Type :: enter,
        LastState :: state(),
        Data :: #raft_state{}
    ) -> gen_statem:state_enter_result(state(), #raft_state{});
    (
        Type :: gen_statem:event_type(),
        Event :: event(),
        Data :: #raft_state{}
    ) -> gen_statem:event_handler_result(state(), #raft_state{}).

witness(enter, LastState, #raft_state{table = Table} = State) ->
    ?RAFT_COUNT(Table, 'witness.enter'),
    ?FUNCTION_NAME =/= LastState andalso
        ?SERVER_LOG_NOTICE(State, "becomes witness from state ~0p.", [LastState]),
    {keep_state, enter_state(?FUNCTION_NAME, State), ?ELECTION_TIMEOUT(State)};

%% [Internal] Advance to newer term when requested
witness(
    internal,
    ?ADVANCE_TERM(NewTerm),
    #raft_state{
        table = Table,
        current_term = CurrentTerm
    } = State
) when NewTerm > CurrentTerm ->
    ?RAFT_COUNT(Table, 'witness.advance_term'),
    ?SERVER_LOG_NOTICE(State, "advancing to new term ~0p.", [NewTerm]),
    {repeat_state, advance_term(?FUNCTION_NAME, NewTerm, undefined, State)};

%% [Protocol] Parse any RPCs in network formats
witness(Type, Event, #raft_state{} = State) when is_tuple(Event), element(1, Event) =:= rpc ->
    handle_rpc(Type, Event, ?FUNCTION_NAME, State);

%% [AppendEntries RPC] Handle incoming heartbeats (5.2, 5.3)
witness(
    _,
    ?REMOTE(Leader, ?APPEND_ENTRIES(PrevLogIndex, PrevLogTerm, Entries, CommitIndex, TrimIndex, LeaderMTimeMs)),
    #raft_state{} = State
) ->
    handle_heartbeat(?FUNCTION_NAME, Leader, PrevLogIndex, PrevLogTerm, Entries, CommitIndex, TrimIndex, LeaderMTimeMs, State);

%% [AppendEntriesResponse RPC] Witnesses should not act upon any incoming heartbeat responses (5.2)
witness(_, ?REMOTE(_, ?APPEND_ENTRIES_RESPONSE(_, _, _, _, _)), #raft_state{}) ->
    keep_state_and_data;

%% [Handover][Handover RPC] Witnesses should not receive handover requests
witness(_, ?REMOTE(Sender, ?HANDOVER(Reference, _, _, _, _)), #raft_state{} = State) ->
    send_rpc(Sender, ?HANDOVER_FAILED(Reference), State),
    keep_state_and_data;

%% [Handover][HandoverFailed RPC] Witnesses should not act upon any incoming failed handover
witness(_, ?REMOTE(_, ?HANDOVER_FAILED(_)), #raft_state{}) ->
    keep_state_and_data;

witness({call, From}, ?TRIGGER_ELECTION_COMMAND(_), #raft_state{}) ->
    {keep_state_and_data, {reply, From, {error, invalid_state}}};

witness({call, From}, ?PROMOTE_COMMAND(_, _), #raft_state{}) ->
    {keep_state_and_data, {reply, From, {error, invalid_state}}};

%% [RequestPreVote RPC] Respond to pre-vote
witness(_, ?REMOTE(Candidate, ?REQUEST_PRE_VOTE(Ref)), #raft_state{} = Data) ->
    handle_request_pre_vote(Candidate, Ref, Data);

%% [PreVote RPC] Pre-votes are only useful to candidates
witness(_, ?REMOTE(_, ?PRE_VOTE(_, _, _, _)), #raft_state{}) ->
    keep_state_and_data;

%% [RequestVote RPC] Handle incoming vote requests (5.2)
witness(_, ?REMOTE(Candidate, ?REQUEST_VOTE(_, CandidateIndex, CandidateTerm, CandidateMTimeMs)), #raft_state{} = State) ->
    handle_request_vote(?FUNCTION_NAME, Candidate, CandidateIndex, CandidateTerm, CandidateMTimeMs, State);

%% [Vote RPC] Votes are only useful to candidates
witness(_, ?REMOTE(_, ?VOTE(_, _)), #raft_state{}) ->
    keep_state_and_data;

%% [State Timeout] Check liveness, but do not restart state.
witness(state_timeout, _, #raft_state{} = State) ->
    update_status(?FUNCTION_NAME, State),
    {keep_state_and_data, ?ELECTION_TIMEOUT(State)};

%% [Command] Defer to common handling for generic RAFT server commands
witness(Type, ?RAFT_COMMAND(_, _) = Event, #raft_state{} = State) ->
    command(?FUNCTION_NAME, Type, Event, State);

%% [Fallback] Report unhandled events
witness(Type, Event, #raft_state{} = State) ->
    ?SERVER_LOG_WARNING(State, "did not know how to handle ~0p event ~0P", [Type, Event, 20]),
    keep_state_and_data.

%%------------------------------------------------------------------------------
%% RAFT Server - State Machine Implementation - Command Handlers
%%------------------------------------------------------------------------------
%% Fallbacks for command calls to the RAFT server when there is no special
%% handling for a command defined within the state-specific callback itself.
%%------------------------------------------------------------------------------

-spec command(
    State :: state(),
    Type :: gen_statem:event_type(),
    Command :: command(),
    Data :: #raft_state{}
) -> gen_statem:event_handler_result(state(), #raft_state{}).

%% [Commit] Non-leader nodes should fail commits with {error, not_leader}.
command(
    State,
    cast,
    ?COMMIT_COMMAND(From, _Op, Priority),
    #raft_state{queues = Queues, leader = Leader} = Data
) when State =/= leader ->
    ?SERVER_LOG_WARNING(
        State,
        Data,
        "commit fails as leader is currently ~0p.",
        [identity_to_server(Leader)]
    ),
    wa_raft_queue:commit_cancelled(Queues, From, {error, not_leader}, Priority),
    keep_state_and_data;

%% [Strong Read] Non-leader nodes are not eligible for strong reads.
command(
    State,
    cast,
    ?READ_COMMAND(From, _, _),
    #raft_state{queues = Queues, leader = Leader} = Data
) when State =/= leader ->
    ?SERVER_LOG_WARNING(
        State,
        Data,
        "strong read fails as leader is currently ~0p.",
        [identity_to_server(Leader)]
    ),
    wa_raft_queue:fulfill_incomplete_read(Queues, From, {error, not_leader}),
    keep_state_and_data;

%% [Notify Complete] Attempt to send more log entries to storage if applicable.
command(
    State,
    cast,
    ?NOTIFY_COMPLETE_COMMAND(),
    #raft_state{application = App, table = Table, queues = Queues} = Data
) when State =:= leader; State =:= follower; State =:= witness ->
    Buffer = ?RAFT_STORAGE_NOTIFY_COMPLETE_BUFFER(App, Table),
    case wa_raft_queue:apply_queue_size(Queues) =< Buffer of
        true ->
            NewState = case State of
                leader -> leader_apply_log(Data);
                _ -> apply_log(State, infinity, Data)
            end,
            {keep_state, NewState};
        false ->
            keep_state_and_data
    end;
command(_, cast, ?NOTIFY_COMPLETE_COMMAND(), #raft_state{}) ->
    keep_state_and_data;

%% [CurrentConfig] Get replica's effective RAFT cluster configuration
command(_, Type, ?CURRENT_CONFIG_COMMAND, #raft_state{} = Data) ->
    reply(Type, config(Data)),
    keep_state_and_data;

%% [Status] Get status of node.
command(State, {call, From}, ?STATUS_COMMAND, #raft_state{} = Data) ->
    {LeaderName, LeaderId} =
        case Data#raft_state.leader of
            undefined -> {undefined, undefined};
            #raft_identity{name = Name, node = Node} -> {Name, Node}
        end,
    Status = [
        {state, State},
        {id, Data#raft_state.self#raft_identity.node},
        {table, Data#raft_state.table},
        {partition, Data#raft_state.partition},
        {partition_path, Data#raft_state.partition_path},
        {current_term, Data#raft_state.current_term},
        {voted_for, Data#raft_state.voted_for},
        {commit_index, Data#raft_state.commit_index},
        {last_applied, Data#raft_state.last_applied},
        {leader_name, LeaderName},
        {leader_id, LeaderId},
        {leader_quorum_ts, Data#raft_state.leader_quorum_ts},
        {leader_commit_index_ts, Data#raft_state.leader_commit_index_ts},
        {pending_high, length(Data#raft_state.pending_high)},
        {pending_low, length(Data#raft_state.pending_low)},
        {pending_read, Data#raft_state.pending_reads > 0},
        {pending_reads, Data#raft_state.pending_reads},
        {queued, maps:size(Data#raft_state.queued)},
        {next_indices, Data#raft_state.next_indices},
        {match_indices, Data#raft_state.match_indices},
        {log_module, wa_raft_log:provider(Data#raft_state.log_view)},
        {log_first, wa_raft_log:first_index(Data#raft_state.log_view)},
        {log_last, wa_raft_log:last_index(Data#raft_state.log_view)},
        {votes, Data#raft_state.votes},
        {inflight_applies, wa_raft_queue:apply_queue_size(Data#raft_state.table, Data#raft_state.partition)},
        {disable_reason, Data#raft_state.disable_reason},
        {config, config(Data)},
        {config_index, config_index(Data)},
        {witness, is_self_witness(Data)}
    ],
    {keep_state_and_data, {reply, From, Status}};

%% [TriggerElection] Request full replica nodes to start a normal election.
command(
    State,
    {call, From},
    ?TRIGGER_ELECTION_COMMAND(TermOrOffset),
    #raft_state{
        application = App,
        current_term = CurrentTerm
    } = Data
) when State =/= stalled, State =/= witness, State =/= disabled ->
    Term = case TermOrOffset of
        current -> CurrentTerm;
        next -> CurrentTerm + 1;
        {next, Offset} -> CurrentTerm + Offset;
        _ -> TermOrOffset
    end,
    case is_integer(Term) andalso Term >= CurrentTerm of
        true ->
            LocalMTimeMs = erlang:monotonic_time(millisecond),
            case {?RAFT_LEADER_ELIGIBLE(App), election_allowed(LocalMTimeMs, normal, Data)} of
                {true, true} ->
                    ?SERVER_LOG_NOTICE(State, Data, "switching to candidate after normal election request.", []),
                    NewData = case Term > CurrentTerm of
                        true -> advance_term(State, Term, undefined, Data);
                        false -> Data
                    end,
                    case State of
                        candidate -> {repeat_state, NewData, {reply, From, ok}};
                        _         -> {next_state, candidate, NewData, {reply, From, ok}}
                    end;
                {false, _} ->
                    ?SERVER_LOG_WARNING(State, Data, "cannot be promoted as candidate while ineligible.", []),
                    {keep_state_and_data, {reply, From, {error, ineligible}}};
                {true, false} ->
                    ?SERVER_LOG_NOTICE(State, Data, "rejecting election request while the normal-election guard is active.", []),
                    {keep_state_and_data, {reply, From, {error, rejected}}}
            end;
        false ->
            ?SERVER_LOG_WARNING(State, Data, "refusing to promote to current, older, or invalid term ~0p.", [Term]),
            {keep_state_and_data, {reply, From, {error, rejected}}}
    end;

%% [Promote] Non-disabled nodes check if eligible to promote and then promote to leader.
command(
    State,
    {call, From},
    ?PROMOTE_COMMAND(TermOrOffset, Force),
    #raft_state{
        application = App,
        table = Table,
        current_term = CurrentTerm,
        leader_quorum_ts = LeaderQuorumTs,
        leader_commit_index_ts = LeaderCommitIndexTs,
        leader = Leader
    } = Data
) when State =/= stalled, State =/= witness, State =/= disabled ->
    Now = erlang:monotonic_time(millisecond),
    Eligible = ?RAFT_LEADER_ELIGIBLE(App),
    HeartbeatGracePeriodMs = ?RAFT_PROMOTION_GRACE_PERIOD(App, Table) * 1000,
    LastLivenessTs = latest_liveness_ts(LeaderQuorumTs, LeaderCommitIndexTs),
    Term = case TermOrOffset of
        current -> CurrentTerm;
        next -> CurrentTerm + 1;
        {next, Offset} -> CurrentTerm + Offset;
        _ -> TermOrOffset
    end,
    Membership = get_config_members(config(Data)),
    Allowed = if
        % Prevent promotions to older or invalid terms
        not is_integer(Term) orelse Term < CurrentTerm ->
            ?SERVER_LOG_WARNING(
                State,
                Data,
                "cannot attempt promotion to current, older, or invalid term ~0p.",
                [Term]
            ),
            invalid_term;
        Term =:= CurrentTerm andalso Leader =/= undefined ->
            ?SERVER_LOG_WARNING(
                State,
                Data,
                "refusing to promote to leader of current term already led by ~0p.",
                [identity_to_server(Leader)]
            ),
            invalid_term;
        % Prevent promotions that will immediately result in a resignation.
        not Eligible ->
            ?SERVER_LOG_WARNING(
                State,
                Data,
                "cannot promote to leader as the node is ineligible.",
                []
            ),
            ineligible;
        State =:= witness ->
            ?SERVER_LOG_WARNING(
                State,
                Data,
                "cannot promote a witness node.",
                []
            ),
            invalid_state;
        % Prevent promotions to any operational state when there is no cluster membership configuration.
        Membership =:= [] ->
            ?SERVER_LOG_WARNING(
                State,
                Data,
                "cannot promote to leader with no existing membership.",
                []
            ),
            invalid_configuration;
        Force ->
            true;
        LastLivenessTs =:= undefined ->
            true;
        Now - LastLivenessTs >= HeartbeatGracePeriodMs ->
            true;
        true ->
            ?SERVER_LOG_WARNING(
                State,
                Data,
                "rejecting request to promote to leader as a valid heartbeat was recently received.",
                []
            ),
            rejected
    end,
    case Allowed of
        true ->
            ?SERVER_LOG_NOTICE(State, Data, "is promoting to leader of term ~0p.", [Term]),
            NewData = case Term > CurrentTerm of
                true -> advance_term(State, Term, node(), Data);
                false -> Data
            end,
            case State of
                leader -> {repeat_state, NewData, {reply, From, ok}};
                _      -> {next_state, leader, NewData, {reply, From, ok}}
            end;
        Reason ->
            {keep_state_and_data, {reply, From, {error, Reason}}}
    end;

%% [Resign] Non-leader nodes cannot resign.
command(State, {call, From}, ?RESIGN_COMMAND, #raft_state{} = Data) when State =/= leader ->
    ?SERVER_LOG_NOTICE(State, Data, "not resigning because we are not leader.", []),
    {keep_state_and_data, {reply, From, {error, not_leader}}};

%% [AdjustMembership] Non-leader nodes cannot adjust their config.
command(
    State,
    Type,
    ?ADJUST_CONFIG_COMMAND(From, Action, _),
    #raft_state{queues = Queues} = Data
) when State =/= leader ->
    ?SERVER_LOG_NOTICE(State, Data, "refusing to adjust config with action ~0p because we are not leader.", [Action]),
    From =/= undefined andalso
        wa_raft_queue:commit_cancelled(Queues, From, {error, not_leader}, high),
    reply(Type, {error, not_leader}),
    {keep_state, Data};

%% [Snapshot Available] Follower and candidate nodes might switch to stalled to install snapshot.
command(
    State,
    Type,
    ?SNAPSHOT_AVAILABLE_COMMAND(_, #raft_log_pos{index = SnapshotIndex}) = Event,
    #raft_state{
        last_applied = LastAppliedIndex
    } = Data
) when State =:= follower; State =:= candidate; State =:= witness ->
    case SnapshotIndex > LastAppliedIndex of
        true ->
            ?SERVER_LOG_NOTICE(State, Data, "at ~0p is notified of a newer snapshot at ~0p.", [LastAppliedIndex, SnapshotIndex]),
            {next_state, stalled, Data, {next_event, Type, Event}};
        false ->
            ?SERVER_LOG_NOTICE(State, Data, "at ~0p is ignoring an older snapshot at ~0p.", [LastAppliedIndex, SnapshotIndex]),
            reply(Type, {error, rejected}),
            keep_state_and_data
    end;

%% [Snapshot Available] Leader and disabled nodes should not install snapshots.
command(
    State,
    Type,
    ?SNAPSHOT_AVAILABLE_COMMAND(_, _),
    #raft_state{}
) when State =:= leader; State =:= disabled ->
    reply(Type, {error, rejected}),
    keep_state_and_data;

%% [Handover Candidates] Non-leader nodes cannot serve handovers.
command(State, {call, From}, ?HANDOVER_CANDIDATES_COMMAND, #raft_state{}) when State =/= leader ->
    {keep_state_and_data, {reply, From, {error, not_leader}}};

%% [Is Peer Ready] Non-leader nodes cannot check peer readiness.
command(State, {call, From}, ?IS_PEER_READY_COMMAND(_), #raft_state{}) when State =/= leader ->
    {keep_state_and_data, {reply, From, {error, not_leader}}};

%% [Handover] Non-leader nodes cannot serve handovers.
command(State, Type, ?HANDOVER_COMMAND(_), #raft_state{}) when State =/= leader ->
    reply(Type, {error, not_leader}),
    keep_state_and_data;

%% [Enable] Non-disabled nodes are already enabled.
command(State, {call, From}, ?ENABLE_COMMAND, #raft_state{}) when State =/= disabled ->
    {keep_state_and_data, {reply, From, {error, already_enabled}}};

%% [Disable] Any state can be disabled by setting a disable reason.
command(State, {call, From}, ?DISABLE_COMMAND(Reason), #raft_state{} = Data) ->
    ?SERVER_LOG_NOTICE(State, Data, "disabling due to ~0p.", [Reason]),
    {next_state, disabled, Data#raft_state{disable_reason = Reason}, {reply, From, ok}};

%% [Bootstrap] Non-stalled nodes are already bootstrapped.
command(_State, {call, From}, ?BOOTSTRAP_COMMAND(_Position, _Config, _Data), #raft_state{}) ->
    {keep_state_and_data, {reply, From, {error, already_bootstrapped}}};

%% [Fallback] Drop unknown command calls.
command(State, Type, Event, #raft_state{} = Data) ->
    ?SERVER_LOG_NOTICE(State, Data, "dropping unhandled ~0p command ~0P", [Type, Event, 20]),
    keep_state_and_data.

%%------------------------------------------------------------------------------
%% RAFT Server - State Machine Implementation - Cluster Configuration Helpers
%%------------------------------------------------------------------------------

%% Return whether or not the specified peer is a member of the provided configuration.
%% Raises an error if the membership list is missing or empty.
-spec is_member(Peer :: peer(), Config :: config()) -> boolean().
is_member(Peer, Config) ->
    lists:member(Peer, config_membership(Config)).

-spec is_self(Peer :: peer(), Data :: #raft_state{}) -> boolean().
is_self({Name, Node}, #raft_state{self = #raft_identity{name = Name, node = Node}}) -> true;
is_self(_, _) -> false.

-spec is_self_member(Data :: #raft_state{}) -> boolean().
is_self_member(#raft_state{self = #raft_identity{name = Name, node = Node}} = Data) ->
    is_member({Name, Node}, config(Data)).

-spec is_self_witness(Data :: #raft_state{}) -> boolean().
is_self_witness(#raft_state{self = #raft_identity{name = Name, node = Node}} = Data) ->
    lists:member({Name, Node}, config_witnesses(config(Data))).

%% Returns true only if the membership of the current configuration contains exactly
%% the provided peer and that the provided peer is not specified as a witness.
-spec is_single_member(Peer :: #raft_identity{} | peer(), Config :: config()) -> IsSingleMember :: boolean().
is_single_member(#raft_identity{name = Name, node = Node}, Config) ->
    is_single_member({Name, Node}, Config);
is_single_member(Peer, #{membership := Membership, witness := Witnesses}) ->
    Membership =:= [Peer] andalso not lists:member(Peer, Witnesses).

-spec config_has_membership(Config :: config()) -> boolean().
config_has_membership(#{membership := Membership}) ->
    Membership =/= [].

%% Get the non-empty participants list from the provided config. Falls back to the
%% membership list if the participants list is missing or empty. Raises an error if
%% both the participants and membership lists are missing or empty.
-spec config_participants(Config :: config()) -> Participants :: membership().
config_participants(#{participants := Participants}) when Participants =/= [] ->
    Participants;
config_participants(Config) ->
    config_membership(Config).

%% Get the non-empty membership list from the provided config. Raises an error
%% if the membership list is missing or empty.
-spec config_membership(Config :: config()) -> Membership :: membership().
config_membership(#{membership := Membership}) when Membership =/= [] ->
    Membership;
config_membership(_) ->
    error(membership_not_set).

-spec config_membership_size(Config :: config()) -> Size :: non_neg_integer().
config_membership_size(Config) ->
    length(config_membership(Config)).

-spec config_witnesses(Config :: config()) -> Witnesses :: [peer()].
config_witnesses(#{witness := Witnesses}) ->
    Witnesses.

-spec config_participant_identities(Config :: config()) -> Peers :: [#raft_identity{}].
config_participant_identities(Config) ->
    [#raft_identity{name = Name, node = Node} || {Name, Node} <- config_participants(Config)].

-spec config_member_identities(Config :: config()) -> Peers :: [#raft_identity{}].
config_member_identities(Config) ->
    [#raft_identity{name = Name, node = Node} || {Name, Node} <- config_membership(Config)].

-spec config_full_member_identities(Config :: config()) -> Replicas :: [#raft_identity{}].
config_full_member_identities(Config) ->
    FullMembers = config_membership(Config) -- config_witnesses(Config),
    [#raft_identity{name = Name, node = Node} || {Name, Node} <- FullMembers].

%% Returns the current effective RAFT configuration. This is the most recent configuration
%% stored in either the RAFT log or the RAFT storage.
-spec config(State :: #raft_state{}) -> Config :: config().
config(#raft_state{log_view = View, cached_config = {ConfigIndex, Config}}) ->
    case wa_raft_log:config(View) of
        {ok, LogConfigIndex, LogConfig} when LogConfigIndex > ConfigIndex ->
            LogConfig;
        {ok, _, _} ->
            % This case will normally only occur when the log has leftover log entries from
            % previous incarnations of the RAFT server that have been applied but not yet
            % trimmed this incarnation.
            Config;
        not_found ->
            Config
    end;
config(#raft_state{log_view = View}) ->
    case wa_raft_log:config(View) of
        {ok, _, LogConfig} -> LogConfig;
        not_found -> make_config()
    end.

-spec config_index(State :: #raft_state{}) -> ConfigIndex :: wa_raft_log:log_index().
config_index(#raft_state{log_view = View, cached_config = {ConfigIndex, _}}) ->
    case wa_raft_log:config(View) of
        {ok, LogConfigIndex, _} ->
            % The case where the log contains a config that is already applied generally
            % only occurs after a restart as any log entries whose trim was deferred
            % will become visible again.
            max(LogConfigIndex, ConfigIndex);
        not_found ->
            ConfigIndex
    end;
config_index(#raft_state{log_view = View}) ->
    case wa_raft_log:config(View) of
        {ok, LogConfigIndex, _} -> LogConfigIndex;
        not_found -> 0
    end.

%% Loads and caches the current configuration stored in the RAFT storage.
%% This configuration is used whenever there is no newer configuration
%% available in the RAFT log and so needs to be kept in sync with what
%% the RAFT server expects is in storage.
-spec load_config(State :: #raft_state{}) -> NewState :: #raft_state{}.
load_config(#raft_state{storage = Storage} = State) ->
    case wa_raft_storage:config(Storage) of
        {ok, #raft_log_pos{index = ConfigIndex}, Config} ->
            State#raft_state{cached_config = {ConfigIndex, normalize_config(Config)}};
        undefined ->
            State#raft_state{cached_config = undefined};
        {error, Reason} ->
            error({could_not_load_config, Reason})
    end.

-spec load_label_state(State :: #raft_state{}) -> LabelState :: wa_raft_label:label().
load_label_state(#raft_state{storage = Storage, label_module = LabelModule}) when LabelModule =/= undefined ->
    case wa_raft_storage:label(Storage) of
        {ok, Label} ->
            Label;
        {error, Reason} ->
            error({failed_to_load_label_state, Reason})
    end;
load_label_state(_) ->
    undefined.

%% Add a new peer to the participants list of the provided cluster
%% configuration.
-spec config_add_participant(Peer :: peer(), Config :: config()) -> config().
config_add_participant(Peer, Config) ->
    Config#{
        participants => lists:umerge([Peer], config_participants(Config))
    }.

%% Add a new peer to the participants and membership lists of the provided
%% cluster configuration.
-spec config_add_member(Peer :: peer(), Config :: config()) -> config().
config_add_member(Peer, Config) ->
    Config#{
        participants => lists:umerge([Peer], config_participants(Config)),
        membership => lists:umerge([Peer], config_membership(Config))
    }.

%% Add a new peer to the participants, membership, and witness lists of the
%% provided cluster configuration.
-spec config_add_witness(Peer :: peer(), Config :: config()) -> config().
config_add_witness(Peer, Config) ->
    Config#{
        participants => lists:umerge([Peer], config_participants(Config)),
        membership => lists:umerge([Peer], config_membership(Config)),
        witness => lists:umerge([Peer], config_witnesses(Config))
    }.

%% Add a peer to just the witness list of the provided cluster configuration.
-spec config_add_witness_only(Peer :: peer(), Config :: config()) -> config().
config_add_witness_only(Peer, Config) ->
    Config#{
        witness => lists:umerge([Peer], config_witnesses(Config))
    }.

%% Add a new peer to the participants and witness lists of the provided
%% cluster configuration (a non-voting witness participant).
-spec config_add_witness_participant(Peer :: peer(), Config :: config()) -> config().
config_add_witness_participant(Peer, Config) ->
    Config#{
        participants => lists:umerge([Peer], config_participants(Config)),
        witness => lists:umerge([Peer], config_witnesses(Config))
    }.

%% Remove a peer from the participants, membership, and witness lists of the
%% provided cluster configuration.
-spec config_remove_participant(Peer :: peer(), Config :: config()) -> config().
config_remove_participant(Peer, Config) ->
    Config#{
        participants => config_participants(Config) -- [Peer],
        membership => config_membership(Config) -- [Peer],
        witness => config_witnesses(Config) -- [Peer]
    }.

%% Remove a peer from the membership list of the provided
%% cluster configuration.
-spec config_remove_member(Peer :: peer(), Config :: config()) -> config().
config_remove_member(Peer, Config) ->
    Config#{
        membership => config_membership(Config) -- [Peer]
    }.

%% After an apply is sent to storage, check to see if it is a new configuration
%% being applied. If it is, then update the cached configuration.
-spec maybe_update_config(
    Index :: wa_raft_log:log_index(),
    Op :: wa_raft_acceptor:command(),
    State :: #raft_state{}
) -> NewState :: #raft_state{}.
maybe_update_config(Index, {config, Config}, State) ->
    State#raft_state{cached_config = {Index, Config}};
maybe_update_config(_, _, State) ->
    State.

%% Convert a mapping of peers to values to a list of values for all members of the
%% cluster, only including those whose value exists in the mapping.
-spec to_member_list(
    Mapping :: #{node() => Value},
    Config :: config()
) -> Existing :: [Value].
to_member_list(Mapping, Config) ->
    [Value || {_, Node} <:- config_membership(Config), {ok, Value} <- [maps:find(Node, Mapping)]].

-spec to_full_member_list(
    Mapping :: #{node() => Value},
    Default :: Value,
    Config :: config()
) -> Normalized :: [Value].
to_full_member_list(Mapping, Default, Config) ->
    FullMembers = config_membership(Config) -- config_witnesses(Config),
    [maps:get(Node, Mapping, Default) || {_, Node} <:- FullMembers].

-spec compute_full_member_max(Mapping :: #{node() => Value}, Default :: Value, Config :: config()) -> Max :: Value.
compute_full_member_max(Mapping, Default, Config) ->
    lists:max([Default | to_full_member_list(Mapping, Default, Config)]).

%% Convert a mapping of peers to values to a list of values for all participants
%% of the cluster, using the provided default value for any participants that are
%% not represented in the mapping. Unlike the membership list, this includes
%% non-voting participants that have been added but not yet promoted to voting
%% members. Used when computing the log trim index so that such participants
%% exert back-pressure on trimming and can catch up from the log rather than
%% being forced onto snapshot catchup. Participants that never make progress
%% cannot pin the log indefinitely because trimming is separately bounded by
%% the maximum retained entries.
-spec to_participant_list(
    Mapping :: #{node() => Value},
    Default :: Value,
    Config :: config()
) -> Normalized :: [Value].
to_participant_list(Mapping, Default, Config) ->
    [maps:get(Node, Mapping, Default) || {_, Node} <:- config_participants(Config)].

%%------------------------------------------------------------------------------
%% RAFT Server - State Machine Implementation - Quorum and Majority
%%------------------------------------------------------------------------------

%% Compute the quorum value of the list formed by converting the given mapping
%% of peers to values to a list of values for all members of the cluster. Members
%% that are not present in the mapping do not contribute to the quorum.
-spec compute_member_quorum(
    Mapping :: #{node() => Value},
    Config :: config()
 ) -> {quorum, Quorum :: Value} | none.
compute_member_quorum(Mapping, Config) ->
    case config_has_membership(Config) of
        true -> compute_quorum(to_member_list(Mapping, Config), config_membership_size(Config));
        false -> none
    end.

%% Returns the largest value that at least a majority of the Total nodes
%% have reached or exceeded, or 'none' if a majority of values are unknown.
-spec compute_quorum(Values :: [Value], Total :: non_neg_integer()) -> {quorum, Quorum :: Value} | none.
compute_quorum(Values, Total) when length(Values) * 2 =< Total ->
    % Quorum requires a majority of values to be known.
    none;
compute_quorum(Values, Total) ->
    % Sort ascending and pick the element at index (length - Total div 2).
    % This element has at least (Total div 2 + 1) values >= it (a majority),
    % making it the largest value that a majority of nodes have reached or exceeded.
    {quorum, lists:nth(length(Values) - Total div 2, lists:sort(Values))}.

-spec find_member_majority(
    Mapping :: #{node() => Value},
    Config :: config()
) -> {found, Majority :: Value} | none.
find_member_majority(Mapping, Config) ->
    case config_has_membership(Config) of
        true -> find_majority(to_member_list(Mapping, Config), config_membership_size(Config));
        false -> none
    end.

%% Find, if it exists, the majority value of the given list fragment. The full
%% list is assumed to have the given size. Only elements of the given list
%% fragment contribute towards a majority. A value is the majority of a list
%% if more than half of the elements of the list are the value.
-spec find_majority(Values :: [Value], Total :: non_neg_integer()) -> {found, Majority :: Value} | none.
find_majority(Values, Total) ->
    find_majority_impl(Values, #{}, Total div 2 + 1).

-spec find_majority_impl(
    Values :: [Value],
    Counts :: #{Value => non_neg_integer()},
    Threshold :: non_neg_integer()
) -> {found, Majority :: Value} | none.
find_majority_impl([], _, _) ->
    none;
find_majority_impl([Value | Values], Counts, Threshold) ->
    case maps:get(Value, Counts, 0) + 1 of
        Threshold -> {found, Value};
        Count -> find_majority_impl(Values, Counts#{Value => Count}, Threshold)
    end.

%%------------------------------------------------------------------------------
%% RAFT Server - State Machine Implementation - Private Functions
%%------------------------------------------------------------------------------

-spec random_election_timeout(#raft_state{}) -> non_neg_integer().
random_election_timeout(#raft_state{application = App, table = Table}) ->
    Max = ?RAFT_ELECTION_TIMEOUT_MAX(App, Table),
    Min = ?RAFT_ELECTION_TIMEOUT_MIN(App, Table),
    Timeout =
        case Max > Min of
            true -> Min + rand:uniform(Max - Min);
            false -> Min
        end,
    case ?RAFT_ELECTION_WEIGHT(App) of
        Weight when Weight > 0, Weight =< ?RAFT_ELECTION_MAX_WEIGHT ->
            % higher weight, shorter timeout so it has more chances to initiate a leader election
            round(Timeout * ?RAFT_ELECTION_MAX_WEIGHT div Weight);
        _ ->
            Timeout * ?RAFT_ELECTION_DEFAULT_WEIGHT
    end.

-spec make_log_entry(Op :: wa_raft_acceptor:op(), Data :: #raft_state{}) -> {wa_raft_log:log_entry(), #raft_state{}}.
make_log_entry(Op, #raft_state{last_label = LastLabel} = Data) ->
    {Entry, NewLabel} = make_log_entry_impl(Op, LastLabel, Data),
    {Entry, Data#raft_state{last_label = NewLabel}}.

-spec make_log_entry_impl(
    Op :: wa_raft_acceptor:op(),
    Data :: #raft_state{}
) -> {wa_raft_log:log_entry(), wa_raft_label:label() | undefined}.
make_log_entry_impl(Op, #raft_state{last_label = LastLabel} = Data) ->
    make_log_entry_impl(Op, LastLabel, Data).

-spec make_log_entry_impl(
    Op :: wa_raft_acceptor:op(),
    LastLabel :: wa_raft_label:label() | undefined,
    Data :: #raft_state{}
) -> {wa_raft_log:log_entry(), wa_raft_label:label() | undefined}.
make_log_entry_impl({Key, Command}, LastLabel, #raft_state{label_module = undefined} = Data) ->
    {make_log_entry_impl(Key, LastLabel, Command, Data), LastLabel};
make_log_entry_impl({Key, Command}, LastLabel, #raft_state{label_module = LabelModule} = Data) ->
    NewLabel = case requires_new_label(Command) of
        true -> LabelModule:new_label(LastLabel, Command);
        false -> LastLabel
    end,
    {make_log_entry_impl(Key, NewLabel, Command, Data), NewLabel}.

-spec make_log_entry_impl(
    Key :: wa_raft_acceptor:key(),
    Label :: wa_raft_label:label() | undefined,
    Command :: wa_raft_acceptor:command(),
    Data :: #raft_state{}
) -> wa_raft_log:log_entry().
make_log_entry_impl(Key, undefined, Command, #raft_state{current_term = CurrentTerm}) ->
    {CurrentTerm, {Key, Command}};
make_log_entry_impl(Key, Label, Command, #raft_state{current_term = CurrentTerm}) ->
    {CurrentTerm, {Key, Label, Command}}.

-spec requires_new_label(Command :: wa_raft_acceptor:command()) -> boolean().
requires_new_label(noop) -> false;
requires_new_label({config, _}) -> false;
requires_new_label(_) -> true.

%% Check if the leader should update the recorded commit index due to an
%% advancement in the log quorum. (5.4.2)
-spec leader_advance_commit_index(Data :: #raft_state{}) -> #raft_state{}.
leader_advance_commit_index(
    #raft_state{
        table = Table,
        log_view = View,
        commit_index = CommitIndex,
        match_indices = MatchIndices,
        first_current_term_log_index = TermStartIndex
    } = Data
) ->
    LastIndex = wa_raft_log:last_index(View),
    AllMatchIndices = MatchIndices#{node() => LastIndex},
    case compute_member_quorum(AllMatchIndices, config(Data)) of
        % Only log entries from the leader's current term can be committed
        % solely by counting replicas (5.4.3).
        {quorum, QuorumIndex} when QuorumIndex < TermStartIndex ->
            ?RAFT_COUNT(Table, 'apply.delay.old'),
            ?SERVER_LOG_WARNING(
                leader,
                Data,
                "unable to establish quorum at ~0p before the start of the current term at ~0p.",
                [QuorumIndex, TermStartIndex]
            ),
            Data;
        {quorum, QuorumIndex} when QuorumIndex > CommitIndex ->
            %% The match-index quorum that produced `QuorumIndex` is itself
            %% first-hand evidence that this leader's commit index reflects
            %% cluster state, so bump `leader_commit_index_ts` alongside the
            %% commit-index advance. `leader_commit_index` is written in the
            %% same breath to preserve the pairing invariant (see
            %% include/wa_raft.hrl): without it a leader promoted without ever
            %% receiving an AppendEntries would step down with
            %% `leader_commit_index = undefined`, forcing `update_status/2` to
            %% report the replica stale regardless of timestamp freshness.
            Data#raft_state{
                commit_index = QuorumIndex,
                leader_commit_index = QuorumIndex,
                leader_commit_index_ts = erlang:monotonic_time(millisecond)
            };
        _ ->
            Data
    end.

-spec leader_apply_log(Data :: #raft_state{}) -> #raft_state{}.
leader_apply_log(
    #raft_state{
        last_applied = LastApplied,
        match_indices = MatchIndices
    } = Data
) ->
    TrimIndex = lists:min(to_participant_list(MatchIndices#{node() => LastApplied}, 0, config(Data))),
    apply_log(leader, TrimIndex, Data).

-spec apply_log(
    State :: state(),
    TrimIndex :: wa_raft_log:log_index() | infinity,
    Data :: #raft_state{}
) -> #raft_state{}.
apply_log(
    State,
    TrimIndex,
    #raft_state{
        application = App,
        table = Table,
        queues = Queues,
        log_view = View,
        commit_index = CommitIndex,
        last_applied = LastApplied
    } = Data0
) when CommitIndex > LastApplied ->
    StartTUsec = erlang:monotonic_time(microsecond),
    case wa_raft_queue:apply_queue_full(Queues) of
        false ->
            % Apply a limited number of log entries (both count and total byte size limited)
            LimitedIndex = min(CommitIndex, LastApplied + ?RAFT_MAX_CONSECUTIVE_APPLY_ENTRIES(App, Table)),
            LimitBytes = ?RAFT_MAX_CONSECUTIVE_APPLY_BYTES(App, Table),
            {ok, {_, #raft_state{log_view = View1, last_applied = NewLastApplied} = Data1}} = wa_raft_log:fold(View, LastApplied + 1, LimitedIndex, LimitBytes,
                fun (Index, Size, Entry, {Index, AccData}) ->
                    wa_raft_queue:reserve_apply(Queues, Size),
                    {Index + 1, apply_op(State, Index, Size, Entry, AccData)}
                end, {LastApplied + 1, Data0}),

            % Perform log trimming since we've now applied some log entries, only keeping
            % at maximum MaxRotateDelay log entries.
            MaxRotateDelay = ?RAFT_MAX_RETAINED_ENTRIES(App, Table),
            RotateIndex = max(LimitedIndex - MaxRotateDelay, min(NewLastApplied, TrimIndex)),
            RotateIndex =/= infinity orelse error(bad_state),
            {ok, View2} = wa_raft_log:rotate(View1, RotateIndex),
            Data2 = Data1#raft_state{log_view = View2},
            ?RAFT_GATHER(Table, 'apply_log.latency_us', erlang:monotonic_time(microsecond) - StartTUsec),
            Data2;
        true ->
            ApplyQueueSize = wa_raft_queue:apply_queue_size(Queues),
            ?RAFT_COUNT(Table, 'apply.delay'),
            ?RAFT_GATHER(Table, 'apply.queue', ApplyQueueSize),
            ?RAFT_GATHER(Table, 'apply_log.latency_us', erlang:monotonic_time(microsecond) - StartTUsec),
            Data0
    end;
apply_log(_, _, #raft_state{} = Data) ->
    Data.

-spec apply_op(
    State :: state(),
    Index :: wa_raft_log:log_index(),
    Size :: non_neg_integer(),
    Entry :: wa_raft_log:log_entry() | undefined,
    Data :: #raft_state{}
) -> #raft_state{}.
apply_op(State, LogIndex, _, _, #raft_state{last_applied = LastApplied} = Data) when LogIndex =< LastApplied ->
    ?SERVER_LOG_WARNING(State, Data, "is skipping applying log entry ~0p because log entries up to ~0p are already applied.", [LogIndex, LastApplied]),
    Data;
apply_op(_, Index, Size, {Term, {Key, Command}}, #raft_state{} = Data) ->
    Record = {Index, {Term, {Key, undefined, Command}}},
    NewData = send_op_to_storage(Index, Record, Size, Data),
    maybe_update_config(Index, Command, NewData);
apply_op(_, Index, Size, {_, {_, _, Command}} = Entry, #raft_state{} = Data) ->
    Record = {Index, Entry},
    NewData = send_op_to_storage(Index, Record, Size, Data),
    maybe_update_config(Index, Command, NewData);
apply_op(State, LogIndex, _, undefined, #raft_state{table = Table, log_view = View} = Data) ->
    ?RAFT_COUNT(Table, 'server.missing.log.entry'),
    ?SERVER_LOG_ERROR(State, Data, "failed to apply ~0p because log entry is missing from log covering ~0p to ~0p.",
        [LogIndex, wa_raft_log:first_index(View), wa_raft_log:last_index(View)]),
    exit({invalid_op, LogIndex});
apply_op(State, LogIndex, _, Entry, #raft_state{table = Table} = Data) ->
    ?RAFT_COUNT(Table, 'server.corrupted.log.entry'),
    ?SERVER_LOG_ERROR(State, Data, "failed to apply unrecognized entry ~0P at ~0p.", [Entry, 20, LogIndex]),
    exit({invalid_op, LogIndex, Entry}).

-spec send_op_to_storage(
    Index :: wa_raft_log:log_index(),
    Record :: wa_raft_log:log_record(),
    Size :: non_neg_integer(),
    Data :: #raft_state{}
) -> #raft_state{}.
send_op_to_storage(Index, Record, Size, #raft_state{storage = Storage, queued = Queued} = Data) ->
    {{From, Priority}, NewQueued} =
        case maps:take(Index, Queued) of
            error -> {{undefined, high}, Queued};
            Value -> Value
        end,
    wa_raft_storage:apply(Storage, From, Record, Size, Priority),
    Data#raft_state{last_applied = Index, queued = NewQueued}.

%%------------------------------------------------------------------------------
%% RAFT Server - State Machine Implementation - State Management
%%------------------------------------------------------------------------------

-spec initial_state(Data :: #raft_state{}) -> state().
%% Start as disabled whenever a disable reason is set
initial_state(#raft_state{disable_reason = Reason}) when Reason =/= undefined ->
    disabled;
%% Start as stalled if no data or configuration is available
initial_state(#raft_state{last_applied = 0}) ->
    stalled;
initial_state(#raft_state{cached_config = undefined}) ->
    stalled;
%% Start as candidate if configured as a single member cluster or
%% otherwise started as follower or witness as configured
initial_state(#raft_state{self = Self} = Data) ->
    case is_single_member(Self, config(Data)) of
        true -> candidate;
        false -> follower_or_witness(Data)
    end.

-spec follower_or_witness(Data :: #raft_state{}) -> follower | witness.
follower_or_witness(Data) ->
    case is_self_witness(Data) of
        false -> follower;
        true -> witness
    end.

%% Setup the RAFT state upon entry into a new RAFT server state.
-spec enter_state(State :: state(), Data :: #raft_state{}) -> #raft_state{}.
enter_state(State, Data0) ->
    Now = erlang:monotonic_time(millisecond),
    Data1 = Data0#raft_state{state_start_ts = Now, handover_wait = undefined},
    Data2 = set_leader_upon_entry(State, Data1),
    Data3 = cancel_pending_upon_entry(State, Data2),
    %% Leader entry unconditionally seeds `leader_quorum_ts = Now` and clears
    %% `heartbeat_reply_ts` so that, under CheckQuorum, the new leader gets the
    %% standard grace window and cannot inherit a stale quorum computation
    %% built from a prior tenure's ACKs. Non-leader states leave the timestamp
    %% fields untouched — the values recorded during the prior tenure remain
    %% valid commit-index freshness evidence until they age out or a new
    %% leader's heartbeat overwrites `leader_commit_index_ts`.
    Data4 = case State of
        leader ->
            Data3#raft_state{leader_quorum_ts = Now, heartbeat_reply_ts = #{}};
        _ ->
            Data3
    end,
    update_current_term_info(State, Data4),
    update_status(State, Data4),
    Data4.

%% If we are entering leader, then ensure that we are set as the current leader.
%% If we are entering any other state, then ensure that we don't have ourselves recorded as such.
-spec set_leader_upon_entry(State :: state(), Data :: #raft_state{}) -> #raft_state{}.
set_leader_upon_entry(leader, #raft_state{self = Self} = Data) ->
    Data#raft_state{leader = Self};
set_leader_upon_entry(_, #raft_state{self = Self, leader = Self} = Data) ->
    Data#raft_state{leader = undefined};
set_leader_upon_entry(_, #raft_state{} = Data) ->
    Data.

%% If we are entering leader, then keep any pending commits buffered from candidacy.
%% If we are entering any other state, then cancel all pending commits and reads.
-spec cancel_pending_upon_entry(State :: state(), Data :: #raft_state{}) -> #raft_state{}.
cancel_pending_upon_entry(leader, Data) ->
    Data;
cancel_pending_upon_entry(_, Data) ->
    cancel_pending({error, not_leader}, Data).

%% Set a new current term and voted-for peer and clear any state that is associated with the previous term.
-spec advance_term(
    State :: state(),
    NewTerm :: wa_raft_log:log_term(),
    VotedFor :: undefined | node(),
    Data :: #raft_state{}
) -> #raft_state{}.
advance_term(
    State,
    NewTerm,
    VotedFor,
    #raft_state{
        current_term = CurrentTerm
    } = Data
) when NewTerm > CurrentTerm ->
    NewData = Data#raft_state{
        current_term = NewTerm,
        voted_for = VotedFor,
        votes = #{},
        pre_vote_ref = undefined,
        pre_votes = #{},
        leader = undefined,
        next_indices = #{},
        match_indices = #{},
        last_applied_indices = #{},
        heartbeat_send_ts = #{},
        handover = undefined,
        handover_wait = undefined,
        handover_lease_state = unaffected
        %% `heartbeat_reply_ts` is deliberately not reset here. It records
        %% recent peer liveness independent of term: a peer that answered a
        %% heartbeat is alive whether or not the term has since advanced, and
        %% in the candidate path `update_heartbeat_reply_ts/2` populates it
        %% from vote responses *after* `advance_term/4` runs. Resetting it
        %% here would either discard valid liveness evidence carried into a
        %% new candidate round or race with that population. Callers that
        %% need a clean slate (e.g. the `?PROMOTE_COMMAND` `Force = true`
        %% branch) must clear it explicitly.
    },
    update_current_term_info(State, NewData),
    ok = wa_raft_durable_state:store(NewData),
    NewData.

%%------------------------------------------------------------------------------
%% RAFT Server - State Machine Implementation - Elections
%%------------------------------------------------------------------------------

%% Whether or not the local replica is eligible to maintain leadership.
%% Generally, this requires that the replica is a member of the cluster and is
%% eligible to be leader. When check quorum is enabled, the leader must also
%% have received heartbeat responses from a quorum of followers recently.
-spec leader_eligible(Data :: #raft_state{}) -> eligible | ineligible | stale.
leader_eligible(#raft_state{application = App, table = Table, leader_quorum_ts = LastQuorumTs} = Data) ->
    case ?RAFT_LEADER_ELIGIBLE(App) andalso is_self_member(Data) of
        false ->
            ineligible;
        true ->
            case ?RAFT_LEADER_CHECK_QUORUM(App, Table) of
                false ->
                    eligible;
                true when LastQuorumTs =:= undefined ->
                    stale;
                true ->
                    GracePeriod = ?RAFT_LIVENESS_GRACE_PERIOD_MS(App, Table),
                    case erlang:monotonic_time(millisecond) - LastQuorumTs =< GracePeriod of
                        true -> eligible;
                        false -> stale
                    end
            end
    end.

%% Whether or not the local replica is eligible to start normal elections.
-spec candidate_eligible(Data :: #raft_state{}) -> boolean().
candidate_eligible(#raft_state{application = App} = Data) ->
    LocalMTimeMs = erlang:monotonic_time(millisecond),
    ?RAFT_LEADER_ELIGIBLE(App) andalso is_self_member(Data) andalso ?RAFT_ELECTION_WEIGHT(App) =/= 0
        andalso election_allowed(LocalMTimeMs, normal, Data).

-spec election_allowed(LocalMTimeMs :: integer(), ElectionType :: election_type(), Data :: #raft_state{}) -> boolean().
election_allowed(LocalMTimeMs, normal, Data) ->
    leader_contact_expired(LocalMTimeMs, Data) andalso quorum_epoch_elapsed(LocalMTimeMs, Data);
election_allowed(_, _, _) ->
    true.

-spec candidate_start_election(
    ElectionType :: election_type(),
    Data :: #raft_state{}
) -> gen_statem:state_enter_result(state(), #raft_state{}).
candidate_start_election(ElectionType, #raft_state{current_term = CurrentTerm} = Data) ->
    NewData = advance_term(candidate, CurrentTerm + 1, node(), Data),
    candidate_request_votes(ElectionType, NewData).

-spec candidate_request_votes(ElectionType :: election_type(), Data :: #raft_state{}) ->
    gen_statem:state_enter_result(state(), #raft_state{}).
candidate_request_votes(ElectionType, #raft_state{self = Self, log_view = View} = NewData) ->

    % Determine the log index and term at which the election will occur.
    LastLogIndex = wa_raft_log:last_index(View),
    {ok, LastLogTerm} = wa_raft_log:term(View, LastLogIndex),

    ?SERVER_LOG_NOTICE(
        candidate,
        NewData,
        "starts ~0p election at ~0p:~0p.",
        [ElectionType, LastLogIndex, LastLogTerm]
    ),

    % Request a vote from all peers and also vote for ourselves.
    % Candidates always vote for themselves at the start of an election.
    LocalMTimeMs = erlang:monotonic_time(millisecond),
    send_rpc_to_all_members(?REQUEST_VOTE(ElectionType, LastLogIndex, LastLogTerm, LocalMTimeMs), NewData),
    send_rpc(Self, ?VOTE(true, LocalMTimeMs), NewData),

    {keep_state, NewData, ?ELECTION_TIMEOUT(NewData)}.

%%------------------------------------------------------------------------------
%% RAFT Server - State Machine Implementation - Leader - Replication
%%------------------------------------------------------------------------------

-spec leader_batch_or_heartbeat(Data :: #raft_state{}) -> gen_statem:event_handler_result(state(), #raft_state{}).
leader_batch_or_heartbeat(#raft_state{table = Table} = Data) ->
    case leader_should_batch(Data) of
        true ->
            ?RAFT_COUNT(Table, 'commit.batch.delay'),
            {keep_state, Data, ?COMMIT_BATCH_TIMEOUT(Data)};
        false ->
            leader_heartbeat(Data)
    end.

-spec leader_should_batch(Data :: #raft_state{}) -> boolean().
leader_should_batch(#raft_state{application = App, table = Table} = Data) ->
    Pending = pending_count(Data),
    ?RAFT_COMMIT_BATCH_INTERVAL(App, Table) > 0 andalso Pending =< ?RAFT_COMMIT_BATCH_MAX_ENTRIES(App, Table).

-spec leader_maybe_heartbeat(#raft_state{}) -> gen_statem:event_handler_result(state(), #raft_state{}).
leader_maybe_heartbeat(Data) ->
    case leader_should_heartbeat(Data) of
        true -> leader_heartbeat(Data);
        false -> {keep_state, Data, ?HEARTBEAT_TIMEOUT(Data)}
    end.

-spec leader_should_heartbeat(#raft_state{}) -> boolean().
leader_should_heartbeat(#raft_state{handover = Handover}) when Handover =/= undefined ->
    false;
leader_should_heartbeat(#raft_state{application = App, table = Table, heartbeat_send_ts = HeartbeatSendTs}) ->
    Latest = lists:max(maps:values(HeartbeatSendTs)),
    Current = erlang:monotonic_time(millisecond),
    Current - Latest > ?RAFT_HEARTBEAT_INTERVAL(App, Table).

-spec leader_heartbeat(#raft_state{}) -> gen_statem:event_handler_result(state(), #raft_state{}).
leader_heartbeat(#raft_state{table = Table} = Data) ->
    case leader_eligible(Data) of
        eligible ->
            NewData = leader_commit_and_replicate(Data),
            update_status(leader, NewData),
            {keep_state, NewData, ?HEARTBEAT_TIMEOUT(NewData)};
        Reason ->
            ?RAFT_COUNT(Table, {'leader.resign', Reason}),
            ?SERVER_LOG_NOTICE(leader, Data, "resigns from leadership because this node is ~0p.", [Reason]),
            {next_state, follower_or_witness(Data), Data}
    end.

-spec leader_commit_and_replicate(#raft_state{}) -> #raft_state{}.
leader_commit_and_replicate(#raft_state{self = Self, table = Table} = Data0) ->
    ?RAFT_COUNT(Table, 'leader.heartbeat'),
    Data1 = commit_pending(Data0, high),
    Data2 = commit_pending(Data1, low),
    FinalData = case is_single_member(Self, config(Data2)) of
        true ->
            Data3 = leader_advance_commit_index(Data2),
            Data4 = leader_apply_log(Data3),
            update_quorum_ts(Data4);
        false ->
            Data2
    end,
    lists:foldl(fun leader_replicate_to_peer/2, FinalData, config_participant_identities(config(FinalData))).

-spec leader_replicate_to_peer(Peer :: #raft_identity{}, State :: #raft_state{}) -> #raft_state{}.
leader_replicate_to_peer(Self, #raft_state{self = Self} = Data) ->
    % Skip sending heartbeat to self
    Data;
leader_replicate_to_peer(
    ?IDENTITY_REQUIRES_MIGRATION(_, FollowerId) = Sender,
    #raft_state{
        application = App,
        table = Table,
        name = Name,
        log_view = View,
        commit_index = CommitIndex,
        next_indices = NextIndices,
        match_indices = MatchIndices,
        heartbeat_send_ts = HeartbeatSendTs,
        first_current_term_log_index = TermStartIndex
    } = State0
) ->
    LocalMTimeMs = erlang:monotonic_time(millisecond),
    FollowerNextIndex = maps:get(FollowerId, NextIndices, TermStartIndex),
    PrevLogIndex = FollowerNextIndex - 1,
    PrevLogTermRes = wa_raft_log:term(View, PrevLogIndex),
    FollowerMatchIndex = maps:get(FollowerId, MatchIndices, 0),
    FollowerMatchIndex =/= 0 andalso
        ?RAFT_GATHER(Table, 'leader.follower.lag', CommitIndex - FollowerMatchIndex),
    LastFollowerHeartbeatSendTs = maps:get(FollowerId, HeartbeatSendTs, undefined),
    State1 = State0#raft_state{heartbeat_send_ts = HeartbeatSendTs#{FollowerId => LocalMTimeMs}},
    LastIndex = wa_raft_log:last_index(View),
    case PrevLogTermRes of %% no log entry to replicate
        not_found ->
            ?RAFT_COUNT(Table, 'leader.heartbeat.not_ready'),
            ?SERVER_LOG_DEBUG(leader, State1, "at ~0p sends empty heartbeat to follower ~0p at ~0p.",
                [CommitIndex, FollowerId, FollowerNextIndex]),
            % Send append entries request.
            {ok, LastTerm} = wa_raft_log:term(View, LastIndex),
            send_rpc(Sender, ?APPEND_ENTRIES(LastIndex, LastTerm, [], CommitIndex, 0, LocalMTimeMs), State1),
            LastFollowerHeartbeatSendTs =/= undefined andalso
                ?RAFT_GATHER(Table, 'leader.heartbeat.interval_ms', erlang:monotonic_time(millisecond) - LastFollowerHeartbeatSendTs),
            State1;
        _ ->
            MaxLogEntries = ?RAFT_HEARTBEAT_MAX_ENTRIES(App, Table),
            MaxHeartbeatSize = ?RAFT_HEARTBEAT_MAX_BYTES(App, Table),
            Config = config(State0),
            Witnesses = config_witnesses(Config),
            Entries = case lists:member({Name, FollowerId}, Witnesses) of
                true ->
                    MaxMatchIndex = compute_full_member_max(MatchIndices, 0, Config),
                    WitnessCountLimit = min(MaxLogEntries, max(0, MaxMatchIndex - FollowerNextIndex + 1)),
                    {ok, RawEntries} = wa_raft_log:get(View, FollowerNextIndex, WitnessCountLimit, MaxHeartbeatSize),
                    case lists:member({Name, FollowerId}, stubbed_witnesses(Config, State0)) of
                        true -> stub_entries_for_witness(RawEntries);
                        false -> RawEntries
                    end;
                false ->
                    {ok, RawEntries} = wa_raft_log:entries(View, FollowerNextIndex, MaxLogEntries, MaxHeartbeatSize),
                    RawEntries
            end,
            {ok, PrevLogTerm} = PrevLogTermRes,
            % track when we send out a heartbeat that is empty but also not at the end of the log
            Entries =:= [] andalso PrevLogIndex =/= LastIndex andalso ?RAFT_COUNT(Table, 'leader.heartbeat.empty'),
            ?RAFT_GATHER(Table, 'leader.heartbeat.size', length(Entries)),
            ?SERVER_LOG_DEBUG(leader, State1, "at ~0p sends heartbeat to follower ~0p at ~0p with ~0p entr(ies).",
                [CommitIndex, FollowerId, FollowerNextIndex, length(Entries)]),
            % Compute trim index.
            TrimIndex = lists:min(to_participant_list(MatchIndices#{node() => LastIndex}, 0, config(State1))),
            % Send append entries request.
            CastResult = send_rpc(Sender, ?APPEND_ENTRIES(PrevLogIndex, PrevLogTerm, Entries, CommitIndex, TrimIndex, LocalMTimeMs), State1),
            NewNextIndices =
                case CastResult of
                    ok ->
                        % pipelining - move NextIndex after sending out logs. If a packet is lost, the follower's AppendEntriesResponse
                        % will return its correct index
                        NextIndices#{FollowerId => PrevLogIndex + length(Entries) + 1};
                    _ ->
                        NextIndices
                end,
            LastFollowerHeartbeatSendTs =/= undefined andalso
                ?RAFT_GATHER(Table, 'leader.heartbeat.interval_ms', erlang:monotonic_time(millisecond) - LastFollowerHeartbeatSendTs),
            State1#raft_state{next_indices = NewNextIndices}
    end.

%% A peer only receives stubbed log entries once the configuration making it a
%% witness has been applied: before that, a lagging peer is still a data replica
%% (and stays one if an uncommitted demotion is truncated), so stubbing entries
%% it is missing would lose committed data on it.
-spec stubbed_witnesses(Config :: config(), Data :: #raft_state{}) -> [peer()].
stubbed_witnesses(Config, #raft_state{cached_config = {_, AppliedConfig}}) ->
    AppliedWitnesses = config_witnesses(AppliedConfig),
    [Peer || Peer <- config_witnesses(Config), lists:member(Peer, AppliedWitnesses)];
stubbed_witnesses(_Config, #raft_state{}) ->
    [].

-spec stub_entries_for_witness([wa_raft_log:log_entry() | binary()]) -> [wa_raft_log:log_entry() | binary()].
stub_entries_for_witness(Entries) ->
    [stub_entry(E) || E <- Entries].

-spec stub_entry(wa_raft_log:log_entry() | binary()) -> wa_raft_log:log_entry() | binary().
stub_entry(Binary) when is_binary(Binary) ->
    Binary;
stub_entry({Term, undefined}) ->
    {Term, undefined};
stub_entry({Term, {Key, Cmd}}) ->
    {Term, {Key, stub_command(Key, Cmd)}};
stub_entry({Term, {Key, Label, Cmd}}) ->
    {Term, {Key, Label, stub_command(Key, Cmd)}}.

-spec stub_command(wa_raft_acceptor:key(), wa_raft_acceptor:command()) -> wa_raft_acceptor:command().
stub_command(?READ_OP, noop) -> noop_omitted;
stub_command(_, noop) -> noop;
stub_command(_, {config, _} = ConfigCmd) -> ConfigCmd;
stub_command(_, _) -> noop_omitted.

%%------------------------------------------------------------------------------
%% RAFT Server - State Machine Implementation - Leader - Pending Commits
%%------------------------------------------------------------------------------

-spec has_pending_commits(Data :: #raft_state{}) -> boolean().
has_pending_commits(#raft_state{pending_high = [], pending_low = []}) ->
    false;
has_pending_commits(#raft_state{}) ->
    true.

-spec pending_count(Data :: #raft_state{}) -> non_neg_integer().
pending_count(#raft_state{pending_high = PendingHigh, pending_low = PendingLow, pending_reads = PendingReads}) ->
    max(length(PendingHigh) + length(PendingLow), PendingReads).

-spec add_pending(
    From :: gen_server:from(),
    Op :: wa_raft_acceptor:op(),
    Priority :: wa_raft_acceptor:priority(),
    Data :: #raft_state{}
) -> #raft_state{}.
add_pending(From, Op, high, #raft_state{pending_high = PendingHigh} = Data) ->
    Data#raft_state{pending_high = [{From, Op} | PendingHigh]};
add_pending(From, Op, low, #raft_state{pending_low = PendingLow} = Data) ->
    Data#raft_state{pending_low = [{From, Op} | PendingLow]}.

-spec commit_pending(Data :: #raft_state{}, Priority :: wa_raft_acceptor:priority()) -> #raft_state{}.
commit_pending(#raft_state{pending_high = [], pending_low = [], pending_reads = 0} = Data, _Priority) ->
    Data;
commit_pending(#raft_state{table = Table, log_view = View, pending_high = PendingHigh, pending_low = PendingLow, queued = Queued} = Data, Priority) ->
    Pending =
        case Priority of
            high ->
                PendingHigh;
            low ->
                PendingLow
        end,
    {Entries, NewLabel} = collect_pending(Data, Priority),
    case Entries of
        [_ | _] ->
            % If we have processed at least one new log entry
            % with the given priority, we try to append to the log.
            case wa_raft_log:try_append(View, Entries, Priority) of
                {ok, NewView} ->
                    % Add the newly appended log entries to the pending queue (which
                    % is kept in reverse order).
                    Last = wa_raft_log:last_index(NewView),
                    {_, NewQueued} =
                        lists:foldl(
                            fun ({From, _Op}, {Index, AccQueued}) ->
                                {Index - 1, AccQueued#{Index => {From, Priority}}}
                            end,
                            {Last, Queued},
                            Pending
                        ),
                    % We can clear pending reads as we've successfully added at
                    % least one new log entry so the leader will proceed to replicate
                    % and establish a new quorum if it is still up to date.
                    Data1 = Data#raft_state{
                        log_view = NewView,
                        last_label = NewLabel,
                        pending_reads = 0,
                        queued = NewQueued
                    },
                    case Priority of
                        high ->
                            Data1#raft_state{pending_high = []};
                        low ->
                            Data1#raft_state{pending_low = []}
                    end;
                skipped ->
                    % Since the append failed, we do not advance to the new label.
                    % We cancel all pending commits and reads.
                    ?RAFT_COUNTV(Table, {'commit.skipped', Priority}, length(Entries)),
                    ?SERVER_LOG_WARNING(leader, Data, "skipped pre-heartbeat sync for ~0p log entr(ies).", [length(Entries)]),
                    cancel_pending({error, commit_stalled}, Data);
                {error, Error} ->
                    ?RAFT_COUNTV(Table, {'commit.error', Priority}, length(Entries)),
                    ?SERVER_LOG_ERROR(leader, Data, "sync failed due to ~0P.", [Error, 20]),
                    error(Error)
            end;
        _ ->
            Data
    end.

-spec collect_pending(Data :: #raft_state{}, Priority :: wa_raft_acceptor:priority()) -> {[wa_raft_log:log_entry()], wa_raft_label:label() | undefined}.
collect_pending(
    #raft_state{pending_high = [], pending_low = [], pending_reads = PendingReads} = Data,
    _Priority
) when PendingReads > 0 ->
    % If the pending queues are empty, then we have at least one pending
    % read but no commits to go along with it.
    {ReadEntry, NewLabel} = make_log_entry_impl({?READ_OP, noop}, Data),
    {[ReadEntry], NewLabel};
collect_pending(#raft_state{last_label = LastLabel, pending_high = PendingHigh, pending_low = PendingLow} = Data, Priority) ->
    % Otherwise, the pending queues are kept in reverse order so fold
    % from the right to ensure that the log entries are labeled
    % in the correct order.
    Pending =
        case Priority of
            high ->
                PendingHigh;
            low ->
                PendingLow
        end,
    {Entries, NewLabel} = lists:foldr(
        fun ({_, Op}, {AccEntries, AccLabel}) ->
            {Entry, NewAccLabel} = make_log_entry_impl(Op, AccLabel, Data),
            {[Entry | AccEntries], NewAccLabel}
        end,
        {[], LastLabel},
        Pending
    ),
    {lists:reverse(Entries), NewLabel}.

-spec cancel_pending(Reason :: wa_raft_acceptor:common_error(), Data :: #raft_state{}) -> #raft_state{}.
cancel_pending(
    Reason,
    #raft_state{
        queues = Queues,
        storage = Storage,
        pending_high = PendingHigh,
        pending_low = PendingLow,
        pending_reads = PendingReads
    } = Data
) ->
    % Pending commits are kept in reverse order. Pending reads are also cancelled.
    PendingHigh =/= [] andalso
        [wa_raft_queue:commit_cancelled(Queues, From, Reason, high) || {From, _Op} <- lists:reverse(PendingHigh)],
    PendingLow =/= [] andalso
        [wa_raft_queue:commit_cancelled(Queues, From, Reason, low) || {From, _Op} <- lists:reverse(PendingLow)],
    PendingReads > 0 andalso
        wa_raft_storage:cancel_reads(Storage, Reason),
    Data#raft_state{pending_high = [], pending_low = [], pending_reads = 0}.

%% Cancel all pending and queued commits and reads with the given error reason.
-spec cancel_pending_and_queued(Reason :: wa_raft_acceptor:common_error(), Data :: #raft_state{}) -> #raft_state{}.
cancel_pending_and_queued(Reason, #raft_state{queues = Queues, queued = Queued} = Data) ->
    NewData = cancel_pending(Reason, Data),
    [wa_raft_queue:commit_cancelled(Queues, From, Reason, Priority) || _ := {From, Priority} <- maps:iterator(Queued, ordered)],
    NewData#raft_state{queued = #{}}.

%%------------------------------------------------------------------------------
%% RAFT Server - State Machine Implementation - Leader - Handover
%%------------------------------------------------------------------------------

-spec get_handover_candidate(Force :: boolean(), State :: #raft_state{}) ->
    {ok, node()} | {error, no_valid_peer}.
get_handover_candidate(false, State) ->
    case get_handover_candidates(State) of
        [] -> {error, no_valid_peer};
        Candidates -> {ok, lists:nth(rand:uniform(length(Candidates)), Candidates)}
    end;
get_handover_candidate(
    true,
    #raft_state{match_indices = MatchIndices, last_applied_indices = LastAppliedIndices} = State
) ->
    Replicas = config_full_member_identities(config(State)),
    Candidates = [
        {MatchIndex, maps:get(Peer, LastAppliedIndices, 0), Peer}
     || ?IDENTITY_REQUIRES_MIGRATION(_, Peer) <- Replicas,
        Peer =/= node(),
        {ok, MatchIndex} <- [maps:find(Peer, MatchIndices)]
    ],
    case Candidates of
        [] ->
            {error, no_valid_peer};
        _ ->
            {_, _, Peer} = lists:max(Candidates),
            {ok, Peer}
    end.

-spec get_handover_eligibility_match_cutoff(State :: #raft_state{}) -> wa_raft_log:log_index().
get_handover_eligibility_match_cutoff(#raft_state{application = App, table = Table, log_view = View}) ->
    wa_raft_log:last_index(View) - ?RAFT_HANDOVER_MAX_ENTRIES(App, Table).

-spec get_handover_eligibility_apply_cutoff(State :: #raft_state{}) -> wa_raft_log:log_index().
get_handover_eligibility_apply_cutoff(#raft_state{application = App, table = Table, log_view = View}) ->
    LastIndex = wa_raft_log:last_index(View),
    case ?RAFT_HANDOVER_MAX_UNAPPLIED_ENTRIES(App, Table) of
        undefined -> LastIndex - ?RAFT_HANDOVER_MAX_ENTRIES(App, Table);
        Limit -> LastIndex - Limit
    end.

-spec get_handover_candidates(State :: #raft_state{}) -> [node()].
get_handover_candidates(State) ->
    Replicas = config_full_member_identities(config(State)),
    MatchCutoffIndex = get_handover_eligibility_match_cutoff(State),
    ApplyCutoffIndex = get_handover_eligibility_apply_cutoff(State),
    [Peer || ?IDENTITY_REQUIRES_MIGRATION(_, Peer) <- Replicas,
        Peer =/= node(),
        is_eligible_for_handover_impl(Peer, MatchCutoffIndex, ApplyCutoffIndex, State)].

-spec is_eligible_for_handover(Peer :: peer(), Data :: #raft_state{}) -> boolean().
is_eligible_for_handover({_, Node}, Data) ->
    MatchCutoffIndex = get_handover_eligibility_match_cutoff(Data),
    ApplyCutoffIndex = get_handover_eligibility_apply_cutoff(Data),
    is_eligible_for_handover_impl(Node, MatchCutoffIndex, ApplyCutoffIndex, Data).

-spec is_eligible_for_handover_impl(
    Node :: node(),
    MatchCutoffIndex :: wa_raft_log:log_index(),
    ApplyCutoffIndex :: wa_raft_log:log_index(),
    Data :: #raft_state{}
) -> boolean().
is_eligible_for_handover_impl(
    Node,
    MatchCutoffIndex,
    ApplyCutoffIndex,
    #raft_state{
        match_indices = MatchIndices,
        last_applied_indices = LastAppliedIndices
    }
) ->
    % A peer whose matching index or last applied index is unknown should not be eligible for handovers.
    case {maps:find(Node, MatchIndices), maps:find(Node, LastAppliedIndices)} of
        {{ok, MatchIndex}, {ok, LastAppliedIndex}} ->
            MatchIndex >= MatchCutoffIndex andalso LastAppliedIndex >= ApplyCutoffIndex;
        _ ->
            false
    end.

%%------------------------------------------------------------------------------
%% RAFT Server - State Machine Implementation - Leader - Configuration Changes
%%------------------------------------------------------------------------------

-spec leader_config_change_allowed(
    Index :: wa_raft_log:log_index() | undefined,
    State :: #raft_state{}
) -> ok | {error, Reason :: term()}.
leader_config_change_allowed(
    Index,
    #raft_state{
        log_view = View,
        commit_index = CommitIndex,
        last_applied = LastApplied,
        cached_config = {CachedConfigIndex, _},
        first_current_term_log_index = TermStartIndex
    } = State
) ->
    % A leader must establish quorum on at least one log entry in the current
    % term because it is ready for a configuration change.
    QuorumReady = CommitIndex >= TermStartIndex,
    % No two configuration changes can be in the log at the same time
    % while both remain uncommitted.
    ConfigIndex = case wa_raft_log:config(View) of
        {ok, LogConfigIndex, _} -> erlang:max(CachedConfigIndex, LogConfigIndex);
        _ -> CachedConfigIndex
    end,
    if
        not QuorumReady ->
            ?SERVER_LOG_NOTICE(
                leader,
                State,
                "at ~0p is not ready for a new configuration because it has not established a quorum in the current term.",
                [CommitIndex]
            ),
            {error, no_quorum};
        ConfigIndex > LastApplied ->
            ?SERVER_LOG_NOTICE(
                leader,
                State,
                "at ~0p is not ready for a new configuration because a new configuration is not yet committed at ~0p.",
                [CommitIndex, ConfigIndex]
            ),
            {error, not_ready};
        Index =:= undefined ->
            ok;
        Index =/= ConfigIndex ->
            ?SERVER_LOG_NOTICE(
                leader,
                State,
                "refuses a new configuration because the configuration at ~0p is not at the required ~0p",
                [ConfigIndex, Index]
            ),
            {error, config_index_mismatch};
        true ->
            ok
    end.

-spec leader_change_config(NewConfig :: wa_raft_server:config(), From :: undefined | gen_server:from(), State :: #raft_state{}) ->
    {ok, NewConfigPosition :: wa_raft_log:log_pos(), NewState :: #raft_state{}} | {error, Reason :: term()}.
leader_change_config(NewConfig, From, #raft_state{log_view = View, current_term = CurrentTerm} = State0) ->
    {LogEntry, State1} = make_log_entry({make_ref(), {config, NewConfig}}, State0),
    case wa_raft_log:try_append(View, [LogEntry]) of
        {ok, NewView} ->
            NewConfigIndex = wa_raft_log:last_index(NewView),
            NewConfigPosition = #raft_log_pos{index = NewConfigIndex, term = CurrentTerm},
            State2 = State1#raft_state{log_view = NewView},
            % When initiated from the commit flow (via wa_raft_acceptor), From is
            % non-undefined and needs to be stored in the queued map so that the
            % storage can reply to the caller when the config change is applied.
            State3 = case From of
                undefined ->
                    State2;
                _ ->
                    Queued = State2#raft_state.queued,
                    State2#raft_state{queued = Queued#{NewConfigIndex => {From, high}}}
            end,
            {ok, NewConfigPosition, State3};
        skipped ->
            {error, commit_stalled};
        {error, Reason} ->
            {error, Reason}
    end.

-spec leader_adjust_config(Action :: config_action(), State :: #raft_state{}) ->
    {ok, NewConfig :: config()} | {error, Reason :: atom()}.
leader_adjust_config(refresh, Data) ->
    {ok, config(Data)};
leader_adjust_config({Action, Peer}, Data) ->
    Config = config(Data),
    IsSelf = is_self(Peer, Data),
    IsReady = is_eligible_for_handover(Peer, Data),
    IsMember = lists:member(Peer, config_membership(Config)),
    IsWitness = lists:member(Peer, config_witnesses(Config)),
    IsParticipant = lists:member(Peer, config_participants(Config)),
    case Action of
        add ->
            if
                IsMember -> {error, already_member};
                IsWitness -> {error, already_witness};
                true -> {ok, config_add_member(Peer, Config)}
            end;
        add_witness ->
            if
                IsMember andalso IsWitness -> {error, already_witness};
                IsMember -> {error, already_member};
                IsParticipant andalso not IsWitness -> {error, not_a_witness};
                true -> {ok, config_add_witness(Peer, Config)}
            end;
        add_participant ->
            if
                IsMember -> {error, already_member};
                IsWitness -> {error, already_witness};
                IsParticipant -> {error, already_participating};
                true -> {ok, config_add_participant(Peer, Config)}
            end;
        add_witness_participant ->
            if
                IsMember -> {error, already_member};
                IsWitness -> {error, already_witness};
                IsParticipant -> {error, already_participating};
                true -> {ok, config_add_witness_participant(Peer, Config)}
            end;
        promote_participant_if_ready ->
            if
                IsMember -> {error, already_member};
                not IsParticipant -> {error, not_a_participant};
                not IsReady -> {error, not_ready};
                true -> {ok, config_add_member(Peer, Config)}
            end;
        remove ->
            if
                IsSelf -> {error, cannot_remove_self};
                not IsParticipant -> {error, not_a_participant};
                true -> {ok, config_remove_participant(Peer, Config)}
            end;
        remove_witness ->
            if
                IsSelf -> {error, cannot_remove_self};
                not IsWitness -> {error, not_a_witness};
                true -> {ok, config_remove_participant(Peer, Config)}
            end;
        remove_membership ->
            if
                IsSelf -> {error, cannot_remove_self};
                not IsMember -> {error, not_a_member};
                true -> {ok, config_remove_member(Peer, Config)}
            end;
        demote_to_witness ->
            if
                IsSelf -> {error, cannot_demote_self};
                not IsParticipant -> {error, not_a_participant};
                IsWitness -> {error, already_witness};
                true -> {ok, config_add_witness_only(Peer, Config)}
            end
    end.

%%------------------------------------------------------------------------------
%% RAFT Server - State Machine Implementation - Log State
%%------------------------------------------------------------------------------

-spec reset_log(Position :: wa_raft_log:log_pos(), Data :: #raft_state{}) -> #raft_state{}.
reset_log(#raft_log_pos{index = Index} = Position, #raft_state{queues = Queues, log_view = View, queued = Queued} = Data) ->
    {ok, NewView} = wa_raft_log:reset(View, Position),
    [wa_raft_queue:commit_cancelled(Queues, From, {error, cancelled}, Priority) || _ := {From, Priority} <- maps:iterator(Queued, ordered)],
    NewData = Data#raft_state{
        log_view = NewView,
        last_applied = Index,
        commit_index = Index,
        queued = #{}
    },
    load_config(NewData).

%%------------------------------------------------------------------------------
%% RAFT Server - State Machine Implementation - Snapshots
%%------------------------------------------------------------------------------

-spec open_snapshot(Root :: string(), Position :: wa_raft_log:log_pos(), Data :: #raft_state{}) -> #raft_state{}.
open_snapshot(Root, Position, #raft_state{storage = Storage} = Data) ->
    ok = wa_raft_storage:open_snapshot(Storage, Root, Position),
    reset_log(Position, Data).

%%------------------------------------------------------------------------------
%% RAFT Server - State Machine Implementation - Heartbeat
%%------------------------------------------------------------------------------

%% Attempt to append the log entries declared by a leader in a heartbeat,
%% apply committed but not yet applied log entries, trim the log, and reset
%% the election timeout timer as necessary.
-spec handle_heartbeat(
    State :: state(),
    Leader :: #raft_identity{},
    PrevLogIndex :: wa_raft_log:log_index(),
    PrevLogTerm :: wa_raft_log:log_term(),
    Entries :: [wa_raft_log:log_entry() | binary()],
    CommitIndex :: wa_raft_log:log_index(),
    TrimIndex :: wa_raft_log:log_index(),
    LeaderMTimeMs :: integer() | undefined,
    Data :: #raft_state{}
) -> gen_statem:event_handler_result(state(), #raft_state{}).

handle_heartbeat(
    State,
    Leader,
    PrevLogIndex,
    PrevLogTerm,
    Entries,
    LeaderCommitIndex,
    TrimIndex,
    LeaderMTimeMs,
    #raft_state{
        application = App,
        table = Table,
        queues = Queues,
        log_view = View,
        commit_index = CommitIndex,
        last_applied = LastApplied
    } = Data0
) ->
    EntryCount = length(Entries),

    ?RAFT_GATHER(Table, {'heartbeat.size', State}, EntryCount),
    EntryCount =/= 0 andalso
        ?SERVER_LOG_DEBUG(State, Data0, "considering appending ~0p log entries in range ~0p to ~0p to log ending at ~0p.",
            [EntryCount, PrevLogIndex + 1, PrevLogIndex + EntryCount, wa_raft_log:last_index(View)]),

    case append_entries(State, PrevLogIndex, PrevLogTerm, Entries, EntryCount, Data0) of
        {ok, Accepted, NewMatchIndex, Data1} ->
            AdjustedLastApplied = max(0, LastApplied - wa_raft_queue:apply_queue_size(Queues)),
            send_rpc(Leader, ?APPEND_ENTRIES_RESPONSE(PrevLogIndex, Accepted, NewMatchIndex, AdjustedLastApplied, LeaderMTimeMs), Data1),

            Data2 = Data1#raft_state{
                leader_commit_index_ts = erlang:monotonic_time(millisecond),
                leader_commit_index = LeaderCommitIndex
            },
            Data3 = case Accepted of
                true ->
                    LocalTrimIndex = case ?RAFT_LOG_ROTATION_BY_TRIM_INDEX(App, Table) of
                        true  -> TrimIndex;
                        false -> infinity
                    end,
                    NewCommitIndex = max(CommitIndex, min(LeaderCommitIndex, NewMatchIndex)),
                    apply_log(State, LocalTrimIndex, Data2#raft_state{commit_index = NewCommitIndex});
                _ ->
                    Data2
            end,
            update_status(State, Data3),
            case follower_or_witness(Data3) of
                State    -> {keep_state, Data3, ?ELECTION_TIMEOUT(Data3)};
                NewState -> {next_state, NewState, Data3}
            end;
        {fatal, Reason} ->
            {next_state, disabled, Data0#raft_state{disable_reason = Reason}}
    end.

%% Append the provided range of the log entries to the local log only if the
%% term of the previous log matches the term stored by the local log,
%% otherwise, truncate the log if the term does not match or do nothing if
%% the previous log entry is not available locally. If an unrecoverable error
%% is encountered, returns a diagnostic that can be used as a reason to
%% disable the current replica.
-spec append_entries(
    State :: state(),
    PrevLogIndex :: wa_raft_log:log_index(),
    PrevLogTerm :: wa_raft_log:log_term(),
    Entries :: [wa_raft_log:log_entry() | binary()],
    EntryCount :: non_neg_integer(),
    Data :: #raft_state{}
) -> {ok, Accepted :: boolean(), NewMatchIndex :: wa_raft_log:log_index(), NewData :: #raft_state{}} | {fatal, Reason :: term()}.

append_entries(
    State,
    PrevLogIndex,
    PrevLogTerm,
    Entries,
    EntryCount,
    #raft_state{
        log_view = View0,
        table = Table,
        queues = Queues,
        commit_index = CommitIndex,
        current_term = CurrentTerm,
        leader = Leader,
        queued = Queued
    } = Data
) ->
    % Compare the incoming heartbeat with the local log to determine what
    % actions need to be taken as part of handling this heartbeat.
    case wa_raft_log:check_heartbeat(View0, PrevLogIndex, [{PrevLogTerm, undefined} | Entries]) of
        {ok, []} ->
            % No append is required as all the log entries in the heartbeat
            % are already in the local log.
            {ok, true, PrevLogIndex + EntryCount, Data};
        {ok, NewEntries} ->
            % No conflicting log entries were found in the heartbeat, but the
            % heartbeat does contain new log entries to be appended to the end
            % of the log.
            case wa_raft_log:try_append(View0, NewEntries) of
                {ok, View1} ->
                    {ok, true, PrevLogIndex + EntryCount, Data#raft_state{log_view = View1}};
                skipped ->
                    NewCount = length(NewEntries),
                    Last = wa_raft_log:last_index(View0),
                    ?SERVER_LOG_WARNING(
                        State,
                        Data,
                        "is not ready to append ~0p log entries in range ~0p to ~0p to log ending at ~0p.",
                        [NewCount, Last + 1, Last + NewCount, Last]
                    ),
                    {ok, false, Last, Data}
            end;
        {conflict, ConflictIndex, [ConflictEntry | _]} when ConflictIndex =< CommitIndex ->
            % A conflict is detected that would result in the truncation of a
            % log entry that the local replica has committed. We cannot validly
            % delete log entries that are already committed because doing so
            % may potentially cause the log entry to be no longer present on a
            % majority of replicas.
            {ok, LocalTerm} = wa_raft_log:term(View0, ConflictIndex),
            {ConflictTerm, _} = if
                is_binary(ConflictEntry) -> binary_to_term(ConflictEntry);
                true -> ConflictEntry
            end,
            ?RAFT_COUNT(Table, {'heartbeat.error.corruption.excessive_truncation', State}),
            ?SERVER_LOG_WARNING(
                State,
                Data,
                "refuses heartbeat at ~0p to ~0p that requires truncation past ~0p (term ~0p vs ~0p) when log entries up to ~0p are already committed.",
                [PrevLogIndex, PrevLogIndex + EntryCount, ConflictIndex, ConflictTerm, LocalTerm, CommitIndex]
            ),
            Fatal = io_lib:format(
                "A heartbeat at ~0p to ~0p from ~0p in term ~0p required truncating past ~0p (term ~0p vs ~0p) when log entries up to ~0p were already committed.",
                [PrevLogIndex, PrevLogIndex + EntryCount, identity_to_server(Leader), CurrentTerm, ConflictIndex, ConflictTerm, LocalTerm, CommitIndex]
            ),
            {fatal, lists:flatten(Fatal)};
        {conflict, ConflictIndex, NewEntries} when ConflictIndex >= PrevLogIndex ->
            % A truncation is required as there is a conflict between the local
            % log and the incoming heartbeat.
            Last = wa_raft_log:last_index(View0),
            ?SERVER_LOG_NOTICE(
                State,
                Data,
                "handling heartbeat at ~0p by truncating local log ending at ~0p to past ~0p.",
                [PrevLogIndex, Last, ConflictIndex]
            ),
            case wa_raft_log:truncate(View0, ConflictIndex) of
                {ok, View1} ->
                    NewQueued = cancel_queued(Queues, ConflictIndex, Last, {error, not_leader}, Queued),
                    case ConflictIndex =:= PrevLogIndex of
                        true ->
                            % If the conflict precedes the heartbeat's log
                            % entries then no append can be performed.
                            {ok, false, wa_raft_log:last_index(View1), Data#raft_state{log_view = View1, queued = NewQueued}};
                        false ->
                            % Otherwise, we can replace the truncated log
                            % entries with those from the current heartbeat.
                            case wa_raft_log:try_append(View1, NewEntries) of
                                {ok, View2} ->
                                    {ok, true, PrevLogIndex + EntryCount, Data#raft_state{log_view = View2, queued = NewQueued}};
                                skipped ->
                                    NewCount = length(NewEntries),
                                    NewLast = wa_raft_log:last_index(View1),
                                    ?SERVER_LOG_WARNING(
                                        State,
                                        Data,
                                        "is not ready to append ~0p log entries in range ~0p to ~0p to log ending at ~0p.",
                                        [NewCount, NewLast + 1, NewLast + NewCount, NewLast]
                                    ),
                                    {ok, false, NewLast, Data#raft_state{log_view = View1, queued = NewQueued}}
                            end
                    end;
                {error, Reason} ->
                    ?RAFT_COUNT(Table, {'heartbeat.truncate.error', State}),
                    ?SERVER_LOG_WARNING(
                        State,
                        Data,
                        "fails to truncate past ~0p while handling heartbeat at ~0p to ~0p due to ~0P",
                        [ConflictIndex, PrevLogIndex, PrevLogIndex + EntryCount, Reason, 30]
                    ),
                    {ok, false, wa_raft_log:last_index(View0), Data}
            end;
        {invalid, out_of_range} ->
            % If the heartbeat is out of range (generally past the end of the
            % log) then ignore and notify the leader of what log entry is
            % required by this replica.
            ?RAFT_COUNT(Table, {'heartbeat.skip.out_of_range', State}),
            EntryCount =/= 0 andalso
                ?SERVER_LOG_WARNING(
                    State,
                    Data,
                    "refuses out of range heartbeat at ~0p to ~0p with local log covering ~0p to ~0p.",
                    [PrevLogIndex, PrevLogIndex + EntryCount, wa_raft_log:first_index(View0), wa_raft_log:last_index(View0)]
                ),
            {ok, false, wa_raft_log:last_index(View0), Data};
        {error, Reason} ->
            ?RAFT_COUNT(Table, {'heartbeat.skip.error', State}),
            ?SERVER_LOG_WARNING(
                State,
                Data,
                "fails to check heartbeat at ~0p to ~0p for validity due to ~0P",
                [PrevLogIndex, PrevLogIndex + EntryCount, Reason, 30]
            ),
            {ok, false, wa_raft_log:last_index(View0), Data}
    end.

-spec cancel_queued(
    Queues :: wa_raft_queue:queues(),
    Start :: wa_raft_log:log_index(),
    End :: wa_raft_log:log_index(),
    Reason :: wa_raft_acceptor:commit_error() | undefined,
    Queued :: #{wa_raft_log:log_index() => {gen_server:from(), wa_raft_acceptor:priority()}}
) -> #{wa_raft_log:log_index() => {gen_server:from(), wa_raft_acceptor:priority()}}.
cancel_queued(_, Start, End, _, Queued) when Start > End; Queued =:= #{} ->
    Queued;
cancel_queued(Queues, Start, End, Reason, Queued) ->
    case maps:take(Start, Queued) of
        {{From, Priority}, NewQueued} ->
            wa_raft_queue:commit_cancelled(Queues, From, Reason, Priority),
            cancel_queued(Queues, Start + 1, End, Reason, NewQueued);
        error ->
            cancel_queued(Queues, Start + 1, End, Reason, Queued)
    end.

%%------------------------------------------------------------------------------
%% RAFT Server - State Machine Implementation - Vote Requests
%%------------------------------------------------------------------------------

%% [RequestPreVote RPC]
-spec handle_request_pre_vote(
    Candidate :: #raft_identity{},
    Ref :: reference(),
    Data :: #raft_state{}
) -> gen_statem:event_handler_result(state(), #raft_state{}).
handle_request_pre_vote(
    Candidate,
    Ref,
    #raft_state{log_view = View} = Data
) ->
    Index = wa_raft_log:last_index(View),
    {ok, Term} = wa_raft_log:term(View, Index),
    LocalMTimeMs = erlang:monotonic_time(millisecond),
    Allowed = leader_contact_expired(LocalMTimeMs, Data) andalso quorum_epoch_elapsed(LocalMTimeMs, Data),
    send_rpc(Candidate, ?PRE_VOTE(Ref, Allowed, Index, Term), Data),
    keep_state_and_data.

%% [RequestVote RPC]
-spec handle_request_vote(
    State :: state(),
    Candidate :: #raft_identity{},
    CandidateIndex :: wa_raft_log:log_index(),
    CandidateTerm :: wa_raft_log:log_term(),
    CandidateMTimeMs :: integer() | undefined,
    Data :: #raft_state{}
) -> gen_statem:event_handler_result(state(), #raft_state{}).
%% A replica with an available vote in the current term should allocate its vote
%% if the candidate's log is at least as up-to-date as the local log. (5.4.1)
handle_request_vote(
    State,
    ?IDENTITY_REQUIRES_MIGRATION(_, CandidateId) = Candidate,
    CandidateIndex,
    CandidateTerm,
    CandidateMTimeMs,
    #raft_state{
        log_view = View,
        voted_for = VotedFor
    } = Data
) when VotedFor =:= undefined; VotedFor =:= CandidateId ->
    Index = wa_raft_log:last_index(View),
    {ok, Term} = wa_raft_log:term(View, Index),
    case {CandidateTerm, CandidateIndex} >= {Term, Index} of
        true ->
            ?SERVER_LOG_NOTICE(
                State,
                Data,
                "decides to vote for candidate ~0p with up-to-date log at ~0p:~0p versus local log at ~0p:~0p.",
                [Candidate, CandidateIndex, CandidateTerm, Index, Term]
            ),
            case VotedFor of
                undefined ->
                    % If this vote request causes the current replica to allocate its vote, then
                    % persist the vote before responding. (Fig. 2)
                    NewData = Data#raft_state{voted_for = CandidateId},
                    wa_raft_durable_state:store(NewData),
                    send_rpc(Candidate, ?VOTE(true, CandidateMTimeMs), NewData),
                    {keep_state, NewData};
                CandidateId ->
                    % Otherwise, the vote allocation did not change, so just send the response.
                    send_rpc(Candidate, ?VOTE(true, CandidateMTimeMs), Data),
                    keep_state_and_data
            end;
        false ->
            ?SERVER_LOG_NOTICE(
                State,
                Data,
                "refuses to vote for candidate ~0p with outdated log at ~0p:~0p versus local log at ~0p:~0p.",
                [Candidate, CandidateIndex, CandidateTerm, Index, Term]
            ),
            send_rpc(Candidate, ?VOTE(false, CandidateMTimeMs), Data),
            keep_state_and_data
    end;
%% A replica that was already allocated its vote to a specific candidate in the
%% current term should ignore vote requests from other candidates. (5.4.1)
handle_request_vote(State, Candidate, _, _, CandidateMTimeMs, #raft_state{voted_for = VotedFor} = Data) ->
    ?SERVER_LOG_NOTICE(
        State,
        Data,
        "refusing to vote for candidate ~0p after previously voting for candidate ~0p in the current term.",
        [Candidate, VotedFor]
    ),
    send_rpc(Candidate, ?VOTE(false, CandidateMTimeMs), Data),
    keep_state_and_data.

%%------------------------------------------------------------------------------
%% RAFT Server - State Machine Implementation - Helpers
%%------------------------------------------------------------------------------

%% Generic reply function for non-RPC requests that operates based on event type.
-spec reply(Type :: enter | gen_statem:event_type(), Message :: term()) -> ok | {error, Reason :: term()}.
reply(cast, _) ->
    ok;
reply({call, From}, Message) ->
    gen_statem:reply(From, Message);
reply(Type, Message) ->
    ?RAFT_LOG_WARNING("Attempted to reply to non-reply event type ~0p with message ~0P.", [Type, Message, 20]),
    ok.

-spec send_rpc(
    Destination :: #raft_identity{},
    Procedure :: normalized_procedure(),
    State :: #raft_state{}
) -> ok | {error, term()}.
send_rpc(Destination, Procedure, #raft_state{current_term = Term} = State) ->
    send_rpc(Destination, Term, Procedure, State).

-spec send_rpc(
    Destination :: #raft_identity{},
    Term :: wa_raft_log:log_term(),
    Procedure :: normalized_procedure(),
    State :: #raft_state{}
) -> ok | {error, term()}.
send_rpc(
    Destination,
    Term,
    ?PROCEDURE(Procedure, Payload),
    #raft_state{self = #raft_identity{name = Name, node = Node}} = State
) ->
    cast(Destination, ?RAFT_NAMED_RPC(Procedure, Term, Name, Node, Payload), State).

-spec send_rpc_to_all_members(ProcedureCall :: normalized_procedure(), State :: #raft_state{}) -> [ok | {error, term()}].
send_rpc_to_all_members(ProcedureCall, #raft_state{self = Self} = State) ->
    [send_rpc(Peer, ProcedureCall, State) || Peer <- config_member_identities(config(State)), Peer =/= Self].

-spec cast(Destination :: #raft_identity{}, RPC :: rpc(), State :: #raft_state{}) -> ok | {error, term()}.
cast(
    #raft_identity{
        name = Name,
        node = Node
    } = Destination,
    Message,
    #raft_state{
        table = Table,
        identifier = Identifier,
        distribution_module = Distribution
    }
) ->
    try Distribution:cast({Name, Node}, Identifier, Message) of
        ok ->
            ok;
        {error, Reason} = Error ->
            ?RAFT_COUNT(Table, {'server.cast.error', Reason}),
            ?RAFT_LOG_DEBUG("Cast to ~p error ~100p", [Destination, Reason]),
            Error;
        Reason ->
            ?RAFT_COUNT(Table, {'server.cast.error', Reason}),
            ?RAFT_LOG_DEBUG("Cast to ~p error ~100p", [Destination, Reason]),
            {error, Reason}
    catch
        _:E ->
            ?RAFT_COUNT(Table, {'server.cast.error', E}),
            ?RAFT_LOG_DEBUG("Cast to ~p error ~100p", [Destination, E]),
            {error, E}
    end.

%% Update the server's current term info in `wa_raft_info`.
-spec update_current_term_info(
    State :: state(),
    Data :: #raft_state{}
) -> ok.
update_current_term_info(
    State,
    #raft_state{
        table = Table,
        partition = Partition,
        self = #raft_identity{node = Node},
        current_term = CurrentTerm,
        leader = Leader
    }
) ->
    LeaderNode = case Leader of
        undefined -> undefined;
        #raft_identity{node = N} -> N
    end,
    CandidateNode = case State of
        candidate -> Node;
        _ -> undefined
    end,
    wa_raft_info:set_current_term_info(Table, Partition, CurrentTerm, LeaderNode, CandidateNode),
    ok.

%% Update the heartbeat reply timestamp for a peer and recompute the quorum timestamp.
-spec update_heartbeat_reply_ts(Peer :: node(), LeaderMTimeMs :: integer() | undefined, Data :: #raft_state{}) -> #raft_state{}.
update_heartbeat_reply_ts(Peer, LeaderMTimeMs, #raft_state{heartbeat_reply_ts = HeartbeatReply} = Data) ->
    LocalMTimeMs = erlang:monotonic_time(millisecond),
    EffectiveTimestamp = case LeaderMTimeMs of
        undefined -> LocalMTimeMs;
        _         -> LeaderMTimeMs
    end,
    case quorum_epoch_elapsed(EffectiveTimestamp, Data) of
        true ->
            NewHeartbeatReply = HeartbeatReply#{Peer => EffectiveTimestamp},
            NewData = Data#raft_state{heartbeat_reply_ts = NewHeartbeatReply},
            update_quorum_ts(LocalMTimeMs, NewData);
        false ->
            Data
    end.

%% Recompute the quorum timestamp from the current heartbeat reply timestamps.
-spec update_quorum_ts(Data :: #raft_state{}) -> #raft_state{}.
update_quorum_ts(Data) ->
    update_quorum_ts(erlang:monotonic_time(millisecond), Data).

%% Recompute the quorum timestamp from the current heartbeat reply timestamps.
-spec update_quorum_ts(
    LocalMTimeMs :: integer(),
    Data :: #raft_state{}
) -> #raft_state{}.
update_quorum_ts(LocalMTimeMs, #raft_state{self = #raft_identity{node = Node}, heartbeat_reply_ts = HeartbeatReply} = Data) ->
    case compute_member_quorum(HeartbeatReply#{Node => LocalMTimeMs}, config(Data)) of
        {quorum, QuorumTs} ->
            case quorum_epoch_elapsed(QuorumTs, Data) of
                true ->
                    NewData = Data#raft_state{leader_quorum_ts = QuorumTs},
                    case NewData#raft_state.handover_lease_state of
                        pending_reconfirmation ->
                            NewData#raft_state{handover_lease_state = unaffected};
                        _ ->
                            NewData
                    end;
                false ->
                    Data
            end;
        _ ->
            Data
    end.

%% Evaluate whether a strong read may be served via the leader read lease
%% instead of a fresh log entry. Returns `hit` if all safety invariants are
%% satisfied, or `{miss, Reason}` describing which invariant blocked the
%% lease. The lease's freshness signal is `leader_quorum_ts` (maintained by
%% `update_quorum_ts/2`); everything else is a purely local invariant check.
%% Also records the age of `leader_quorum_ts` for sizing observability.
-spec try_lease_read(ReadIndex :: wa_raft_log:log_index(), Data :: #raft_state{}) ->
    hit | {miss, handover | pending_reconfirmation | quorum_epoch | not_current_term | no_quorum_ts | stale | not_applied | disabled}.
try_lease_read(ReadIndex, #raft_state{
    application = App,
    table = Table,
    handover = Handover,
    handover_lease_state = HandoverLeaseState,
    commit_index = CommitIndex,
    last_applied = LastApplied,
    leader_quorum_ts = LastQuorumTs,
    first_current_term_log_index = FirstCurrentTermLogIndex
} = Data) ->
    LeaseMs = ?RAFT_LEADER_READ_LEASE_MS(App, Table),
    EpochReady = case LastQuorumTs of
        undefined -> false;
        _ -> quorum_epoch_elapsed(LastQuorumTs, Data)
    end,
    if
        LeaseMs =< 0 ->
            {miss, disabled};
        Handover =/= undefined ->
            {miss, handover};
        HandoverLeaseState =:= in_progress ->
            {miss, handover};
        HandoverLeaseState =:= pending_reconfirmation ->
            {miss, pending_reconfirmation};
        CommitIndex < FirstCurrentTermLogIndex ->
            {miss, not_current_term};
        LastQuorumTs =:= undefined ->
            {miss, no_quorum_ts};
        not EpochReady ->
            {miss, quorum_epoch};
        LastApplied < ReadIndex ->
            {miss, not_applied};
        true ->
            Age = erlang:monotonic_time(millisecond) - LastQuorumTs,
            ?RAFT_GATHER(Table, 'leader.read.lease.age_ms', Age),
            case Age =< LeaseMs of
                true -> hit;
                false -> {miss, stale}
            end
    end.

%% Update the server's current status in `wa_raft_info`.
%% For stalled, disabled:
%%  - Never live and always lagging and stale.
%% For leaders:
%%  - Liveness is determined based on the age of the most recent quorum
%%    determined by accepted heartbeat responses from followers.
%%  - Lagging and staleness is the opposite of liveness.
%% For followers, candidates and witnesses:
%%  - Liveness is determined based on the timeliness of the last heartbeat
%%    received from a leader
%%  - Lagging is determined based on the number of log entries that are
%%    committed but not yet applied locally
%%  - Staleness is determined based on whether the current server state
%%    supports reading and lagging.
-spec update_status(State :: state(), Data :: #raft_state{}) -> ok.
update_status(
    State,
    #raft_state{
        table = Table,
        partition = Partition
    }
) when State =:= stalled; State =:= disabled ->
    wa_raft_info:set_status(Table, Partition, State, false, true, true),
    ok;
update_status(
    State,
    #raft_state{
        application = App,
        name = Name,
        table = Table,
        partition = Partition,
        leader_quorum_ts = LastQuorumTs
    } = Data
) when State =:= leader ->

    % If the quorum of the most recent follower heartbeat acknowledgement
    % timestamps is too old, then the leader is considered stale.
    NowTs = erlang:monotonic_time(millisecond),
    QuorumAge = case LastQuorumTs of
        undefined -> infinity;
        _ -> NowTs - LastQuorumTs
    end,
    QuorumGrace = ?RAFT_LEADER_STALE_INTERVAL(App, Table),
    NewLive = QuorumAge =< QuorumGrace,

    % Status should always exist while server is running
    {CachedState, CachedLive, _, _} = wa_raft_info:get_status(Table, Partition),

    case NewLive of
        CachedLive ->
            ok;
        true ->
            ?SERVER_LOG_NOTICE(
                leader,
                Data,
                "is live after heartbeat quorum age drops to ~0p ms (within ~0p ms grace period)",
                [QuorumAge, QuorumGrace]
            );
        false ->
            ?SERVER_LOG_NOTICE(
                leader,
                Data,
                "is no longer live after heartbeat quorum age rises to ~0p ms (outside ~0p ms grace period)",
                [QuorumAge, QuorumGrace]
            )
    end,

    % Update status and message queue length if necessary
    State =:= CachedState andalso NewLive =:= CachedLive orelse
        wa_raft_info:set_status(Table, Partition, leader, NewLive, not NewLive, not NewLive),
    wa_raft_info:refresh_message_queue_length(Name),
    ok;
update_status(
    State,
    #raft_state{
        application = App,
        name = Name,
        table = Table,
        partition = Partition,
        last_applied = LastApplied,
        leader_quorum_ts = LeaderQuorumTs,
        leader_commit_index_ts = LeaderCommitIndexTs,
        leader_commit_index = LeaderCommitIndex
    } = Data
) when State =:= follower; State =:= candidate; State =:= witness ->
    Now = erlang:monotonic_time(millisecond),
    LivenessGrace = ?RAFT_LIVENESS_GRACE_PERIOD_MS(App, Table),
    StalenessEntries = ?RAFT_STALE_GRACE_PERIOD_ENTRIES(App, Table),
    NewLive =
        LeaderCommitIndexTs =/= undefined andalso
            LeaderCommitIndexTs + LivenessGrace >= Now,
    %% Freshness = latest instant at which this replica's `LeaderCommitIndex`
    %% was known to match cluster state. Two independent writers contribute:
    %% the non-leader AppendEntries handler (which co-writes
    %% `leader_commit_index_ts` alongside `leader_commit_index`) and, when
    %% carried over from a prior tenure, the leader-side commit-advance in
    %% `leader_advance_commit_index/1` (which bumps `leader_commit_index_ts`)
    %% and the peer-ACK-driven `leader_quorum_ts`. Take the max because
    %% either signal alone is sufficient evidence of freshness.
    FreshTs = latest_liveness_ts(LeaderQuorumTs, LeaderCommitIndexTs),
    DataUnknown =
        FreshTs =:= undefined orelse
            FreshTs + LivenessGrace < Now,
    NewLagging =
        DataUnknown orelse
            LeaderCommitIndex =:= undefined orelse
            LeaderCommitIndex >= LastApplied + StalenessEntries,
    NewStale = NewLagging orelse State =:= witness,

    % Status should always exist while server is running
    {CachedState, CachedLive, CachedLagging, CachedStale} = wa_raft_info:get_status(Table, Partition),

    case NewLive of
        CachedLive ->
            ok;
        true ->
            ?SERVER_LOG_NOTICE(
                State,
                Data,
                "is now live after commit index is updated ~0p ms ago (=< ~0p ms).",
                [elapsed_since(Now, LeaderCommitIndexTs), LivenessGrace]
            );
        false ->
            ?SERVER_LOG_NOTICE(
                State,
                Data,
                "is no longer live as commit index was last updated ~0p ms ago (> ~0p ms).",
                [elapsed_since(Now, LeaderCommitIndexTs), LivenessGrace]
            )
    end,

    case NewLagging of
        CachedLagging ->
            ok;
        true when DataUnknown ->
            ?SERVER_LOG_NOTICE(
                State,
                Data,
                "is stale as commit index is not up to date with updated quorum ~0p ms ago and commit index ~0p ms ago (> ~0p ms).",
                [elapsed_since(Now, LeaderQuorumTs), elapsed_since(Now, LeaderCommitIndexTs), LivenessGrace]
            );
        true ->
            ?SERVER_LOG_NOTICE(
                State,
                Data,
                "is stale as last applied at ~0p is ~0p behind leader's commit index of ~0p (> ~0p).",
                [LastApplied, elapsed_since(LeaderCommitIndex, LastApplied), LeaderCommitIndex, StalenessEntries]
            );
        false ->
            ?SERVER_LOG_NOTICE(State, Data, "is no longer stale.", [])
    end,

    State =:= CachedState andalso NewLive =:= CachedLive andalso NewLagging =:= CachedLagging andalso NewStale =:= CachedStale orelse
        wa_raft_info:set_status(Table, Partition, State, NewLive, NewLagging, NewStale),
    wa_raft_info:refresh_message_queue_length(Name),
    ok.

-spec elapsed_since(Now :: integer() | undefined, Then :: integer() | undefined) -> unknown | integer().
elapsed_since(undefined, _) -> unknown;
elapsed_since(_, undefined) -> unknown;
elapsed_since(Now, Then) -> Now - Then.

-spec quorum_epoch_elapsed(LocalMTimeMs :: integer(), Data :: #raft_state{}) -> boolean().
quorum_epoch_elapsed(_, #raft_state{quorum_epoch_ts = undefined}) ->
    true;
quorum_epoch_elapsed(LocalMTimeMs, #raft_state{quorum_epoch_ts = EpochTs}) ->
    LocalMTimeMs > EpochTs.

-spec leader_contact_expired(LocalMTimeMs :: integer(), Data :: #raft_state{}) -> boolean().
leader_contact_expired(LocalMTimeMs, #raft_state{application = App, table = Table} = Data) ->
    leader_delay(LocalMTimeMs, Data) > ?RAFT_ELECTION_TIMEOUT_MIN(App, Table).

-spec startup_grace(Data :: #raft_state{}) -> integer().
startup_grace(#raft_state{application = App, table = Table}) ->
    max(?RAFT_STARTUP_GRACE_PERIOD_MS(App, Table), ?RAFT_ELECTION_TIMEOUT_MIN(App, Table)).

-spec leader_delay(LocalMTimeMs :: integer(), Data :: #raft_state{}) -> infinity | integer().
leader_delay(LocalMTimeMs, #raft_state{leader_quorum_ts = LeaderQuorumTs, leader_commit_index_ts = LeaderCommitIndexTs}) ->
    timestamp_delay(LocalMTimeMs, latest_liveness_ts(LeaderQuorumTs, LeaderCommitIndexTs)).

-spec timestamp_delay(LocalMTimeMs :: integer(), Timestamp :: undefined | integer()) -> infinity | integer().
timestamp_delay(_, undefined) -> infinity;
timestamp_delay(LocalMTimeMs, Timestamp) -> LocalMTimeMs - Timestamp.

%% Return the more recent of the two liveness timestamps, treating `undefined`
%% as `-infinity`. If both are `undefined`, returns `undefined`. Used by call
%% sites that want to answer "was a leader recently active from this replica's
%% perspective" from either heartbeat reception or self-advance evidence.
-spec latest_liveness_ts(undefined | integer(), undefined | integer()) -> undefined | integer().
latest_liveness_ts(undefined, undefined) -> undefined;
latest_liveness_ts(undefined, Ts)        -> Ts;
latest_liveness_ts(Ts, undefined)        -> Ts;
latest_liveness_ts(Ts1, Ts2)             -> max(Ts1, Ts2).

%% Check if the leader should send a storage snapshot to this follower and request
%% if necessary.
-spec leader_maybe_request_snapshot(
    Follower :: node(),
    FollowerLastIndex :: wa_raft_log:log_index(),
    FollowerLastAppliedIndex :: wa_raft_log:log_index() | undefined,
    State :: #raft_state{}
) -> ok.
leader_maybe_request_snapshot(
    Follower,
    FollowerLastIndex,
    FollowerLastAppliedIndex,
    #raft_state{log_view = View} = State
) ->
    FirstIndex = wa_raft_log:first_index(View),
    leader_should_send_snapshot(FirstIndex, FollowerLastIndex, FollowerLastAppliedIndex, State) andalso
        request_snapshot_for_follower(Follower, State),
    ok.

%% Leaders should send a storage snapshot to a follower instead of replicating
%% when the follower:
%%  * is stalled or otherwise missing their entire log,
%%  * requires a log entry that is already rotated out, or
%%  * is very far behind (past the snapshot catchup threshold).
-spec leader_should_send_snapshot(
    FirstIndex :: wa_raft_log:log_index(),
    FollowerLastIndex :: wa_raft_log:log_index(),
    FollowerLastAppliedIndex :: wa_raft_log:log_index() | undefined,
    State :: #raft_state{}
) -> boolean().
leader_should_send_snapshot(_, 0, _, _) ->
    true;
leader_should_send_snapshot(FirstIndex, FollowerLastIndex, _, _) when FirstIndex > FollowerLastIndex ->
    true;
leader_should_send_snapshot(_, _, undefined, _) ->
    false;
leader_should_send_snapshot(_, FollowerLastIndex, FollowerLastAppliedIndex, #raft_state{application = App, table = Table}) ->
    SnapshotCatchupThreshold = ?RAFT_SNAPSHOT_CATCHUP_THRESHOLD(App, Table),
    FollowerLastIndex - FollowerLastAppliedIndex > SnapshotCatchupThreshold.

%% Request snapshot catchup asynchronously when transport capacity is available.
-spec request_snapshot_for_follower(Follower :: node(), State :: #raft_state{}) -> ok.
request_snapshot_for_follower(
    FollowerId,
    #raft_state{
        application = App,
        name = Name,
        table = Table,
        partition = Partition
    } = State
) ->
    Witness = lists:member({Name, FollowerId}, stubbed_witnesses(config(State), State)),
    wa_raft_snapshot_catchup:catchup(App, Name, FollowerId, Table, Partition, Witness).

-spec identity_to_server(Identity :: #raft_identity{} | undefined) -> {Name :: atom(), Node :: node()} | undefined.
identity_to_server(undefined) ->
    undefined;
identity_to_server(#raft_identity{name = Name, node = Node}) ->
    {Name, Node}.
