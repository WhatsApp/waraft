% @format
%% Copyright (c) Meta Platforms, Inc. and affiliates. All rights reserved.
%%
%% This source code is licensed under the Apache 2.0 license found in
%% the LICENSE file in the root directory of this source tree.

-module(wa_raft_env_SUITE).
-oncall("whatsapp_msgd").
-moduledoc """
Configuration precedence and table overrides in `wa_raft_env`.
""".

-export([
    all/0,
    global_fallback/1,
    search_order/1,
    table_overrides/1,
    hierarchical_table_overrides/1,
    sparse_global_table_overrides/1,
    partition_provider/1,
    election_weight/1
]).

-include_lib("wa_raft/include/wa_raft.hrl").

all() ->
    [
        global_fallback,
        search_order,
        table_overrides,
        hierarchical_table_overrides,
        sparse_global_table_overrides,
        partition_provider,
        election_weight
    ].

global_fallback(_Config) ->
    Key = raft_max_pending_applies,
    with_env(
        [{wa_raft, Key, 7}],
        fun() ->
            {ok, 7} = wa_raft_env:get_env([], Key),
            {ok, 7} = wa_raft_env:get_table_env([], test, Key),
            ok
        end
    ),
    with_env(
        [{wa_raft, Key, undefined}],
        fun() ->
            undefined = wa_raft_env:get_env([], Key),
            23 = wa_raft_env:get_env([], Key, 23),
            23 = wa_raft_env:get_table_env([], test, Key, 23),
            ok
        end
    ).

search_order(_Config) ->
    with_env(
        [
            {wa_raft_env_test_app, raft_max_pending_applies, 3},
            {wa_raft_env_test_parent, raft_max_pending_applies, 5},
            {wa_raft, raft_max_pending_applies, 7}
        ],
        fun() ->
            Key = raft_max_pending_applies,
            {ok, 3} = wa_raft_env:get_env([wa_raft_env_test_app, wa_raft_env_test_parent], Key),
            {ok, 5} = wa_raft_env:get_env([wa_raft_env_test_parent, wa_raft_env_test_app], Key),
            {ok, 7} = wa_raft_env:get_env([wa_raft_env_test_missing], Key),
            ok
        end
    ).

table_overrides(_Config) ->
    Key = raft_max_pending_applies,
    Override = {table_overrides, #{special => 11}, 13},
    with_env(
        [{wa_raft, Key, Override}],
        fun() ->
            {ok, 11} = wa_raft_env:get_table_env([], special, Key),
            {ok, 13} = wa_raft_env:get_table_env([], other, Key),
            {ok, Override} = wa_raft_env:get_env([], Key),
            ok
        end
    ),
    with_env(
        [
            {wa_raft_env_test_app, raft_max_pending_applies, {table_overrides, #{special => 2}, 4}},
            {wa_raft, raft_max_pending_applies, Override}
        ],
        fun() ->
            {ok, 2} = wa_raft_env:get_table_env([wa_raft_env_test_app], special, Key),
            {ok, 4} = wa_raft_env:get_table_env([wa_raft_env_test_app], other, Key),
            ok
        end
    ).

hierarchical_table_overrides(_Config) ->
    Key = raft_max_pending_applies,
    Apps = [wa_raft_env_test_app, wa_raft_env_test_parent],
    Local = {table_overrides, #{local => 0, explicit_undefined => undefined}},
    with_env(
        [
            {wa_raft_env_test_app, raft_max_pending_applies, Local},
            {wa_raft_env_test_parent, raft_max_pending_applies, {table_overrides, #{local => 99, parent => 5}}},
            {wa_raft, Key, {table_overrides, #{global => 7}, 8}}
        ],
        fun() ->
            {ok, 0} = wa_raft_env:get_table_env(Apps, local, Key),
            {ok, undefined} = wa_raft_env:get_table_env(Apps, explicit_undefined, Key),
            {ok, 5} = wa_raft_env:get_table_env(Apps, parent, Key),
            {ok, 7} = wa_raft_env:get_table_env(Apps, global, Key),
            {ok, 8} = wa_raft_env:get_table_env(Apps, other, Key),
            {ok, Local} = wa_raft_env:get_env(Apps, Key),
            ok
        end
    ).

sparse_global_table_overrides(_Config) ->
    Key = raft_max_pending_applies,
    Override = {table_overrides, #{listed => 7, explicit_undefined => undefined}},
    with_env(
        [{wa_raft, Key, Override}],
        fun() ->
            {ok, 7} = wa_raft_env:get_table_env([], listed, Key),
            {ok, undefined} = wa_raft_env:get_table_env([], explicit_undefined, Key),
            undefined = wa_raft_env:get_table_env([], other, Key),
            23 = wa_raft_env:get_table_env([], other, Key, 23),
            {ok, Override} = wa_raft_env:get_env([], Key),
            ok
        end
    ).

partition_provider(Config) ->
    with_env(
        [
            {wa_raft, raft_database, proplists:get_value(priv_dir, Config)},
            {wa_raft, raft_transport_module, ?MODULE}
        ],
        fun() ->
            Options = wa_raft_part_sup:prepare_spec(wa_raft_env_test_missing, #{table => env_test, partition => 1}),
            ?MODULE = Options#raft_options.transport_module,
            Explicit = wa_raft_part_sup:prepare_spec(wa_raft_env_test_missing, #{
                table => env_test, partition => 2, transport_module => wa_raft_dist_transport
            }),
            wa_raft_dist_transport = Explicit#raft_options.transport_module,
            ok
        end
    ).

election_weight(_Config) ->
    with_env(
        [{wa_raft, ?RAFT_ELECTION_WEIGHT, undefined}],
        fun() ->
            ?RAFT_ELECTION_DEFAULT_WEIGHT = wa_raft_env:election_weight([]),
            ?RAFT_ELECTION_DEFAULT_WEIGHT = wa_raft_env:election_weight(wa_raft_env_test_missing),
            ok
        end
    ),
    with_env(
        [{wa_raft, ?RAFT_ELECTION_WEIGHT, 5}],
        fun() ->
            5 = wa_raft_env:election_weight([]),
            5 = wa_raft_env:election_weight(wa_raft_env_test_missing),
            try
                wa_raft_env:set_election_weight_override(wa_raft_env_test_missing, 0),
                0 = wa_raft_env:election_weight(wa_raft_env_test_missing),
                0 = wa_raft_env:election_weight([wa_raft_env_test_missing])
            after
                persistent_term:erase({wa_raft_env, election_weight, wa_raft_env_test_missing})
            end,
            ok
        end
    ).

-spec with_env(Settings :: [{atom(), atom(), term()}], Test :: fun(() -> ok)) -> ok.
with_env(Settings, Test) ->
    Saved = [{App, Key, application:get_env(App, Key)} || {App, Key, _} <- Settings],
    try
        [set_env(App, Key, Value) || {App, Key, Value} <- Settings],
        Test()
    after
        % Keep these tests isolated in runtimes without application-state test hooks.
        [
            case Value of
                undefined -> application:unset_env(App, Key);
                {ok, Previous} -> application:set_env(App, Key, Previous)
            end
         || {App, Key, Value} <- Saved
        ]
    end.

-spec set_env(App :: atom(), Key :: atom(), Value :: term()) -> ok.
set_env(App, Key, undefined) ->
    application:unset_env(App, Key);
set_env(App, Key, Value) ->
    application:set_env(App, Key, Value).
