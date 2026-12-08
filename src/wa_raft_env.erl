%%% Copyright (c) Meta Platforms, Inc. and affiliates. All rights reserved.
%%%
%%% This source code is licensed under the Apache 2.0 license found in
%%% the LICENSE file in the root directory of this source tree.

-module(wa_raft_env).

-moduledoc """
This module contains utility functions for consulting application
configuration in the OTP application environment according to the search
order configured for each RAFT partition.
""".

-compile(warn_missing_spec_all).

%% Config API
-export([
    database_path/1,
    election_weight/1,
    set_election_weight_override/2
]).

%% Internal API
-export([
    get_env/2,
    get_env/3,
    get_table_env/3,
    get_table_env/4
]).

-include_lib("wa_raft/include/wa_raft.hrl").

-type scope() :: Application :: atom() | {Table :: wa_raft:table(), Partition :: wa_raft:partition()} | SearchApps :: [atom()].

-define(ELECTION_WEIGHT_OVERRIDE(App), {?MODULE, election_weight, App}).

%%-------------------------------------------------------------------
%% Config API
%%-------------------------------------------------------------------

-spec database_path(Scope :: scope()) -> Root :: file:filename().
database_path(Scope) ->
    case get_env(Scope, ?RAFT_DATABASE) of
        {ok, Root} -> Root;
        undefined  -> error({no_configured_database_path, Scope})
    end.

-spec election_weight(Scope :: scope()) -> Weight :: non_neg_integer().
election_weight(Scope) ->
    Apps = search_apps(Scope),
    Override =
        case Apps of
            [App | _] -> persistent_term:get(?ELECTION_WEIGHT_OVERRIDE(App), undefined);
            [] when is_atom(Scope) -> persistent_term:get(?ELECTION_WEIGHT_OVERRIDE(Scope), undefined);
            [] -> undefined
        end,
    case Override of
        undefined ->
            case get_env_impl(Apps, ?RAFT_ELECTION_WEIGHT, app) of
                undefined -> ?RAFT_ELECTION_DEFAULT_WEIGHT;
                {ok, Weight} -> Weight
            end;
        Weight ->
            Weight
    end.

-spec set_election_weight_override(App :: atom(), Weight :: non_neg_integer()) -> ok.
set_election_weight_override(App, Weight) ->
    persistent_term:put(?ELECTION_WEIGHT_OVERRIDE(App), Weight).

%%-------------------------------------------------------------------
%% Internal API
%%-------------------------------------------------------------------

-spec get_env(Scope :: scope(), Key :: atom()) -> {ok, Value :: dynamic()} | undefined.
get_env(Scope, Key) ->
    get_env_impl(search_apps(Scope), Key, app).

-spec get_env(Scope :: scope(), Key :: atom(), Default :: Value) -> Value.
get_env(Scope, Key, Default) ->
    case get_env(Scope, Key) of
        {ok, Value} -> Value;
        undefined   -> Default
    end.

-spec get_env_impl(SearchApps :: [atom()], Key :: atom(), Lookup :: app | {table, wa_raft:table()}) ->
    {ok, Value :: dynamic()} | undefined.
get_env_impl([], Key, Lookup) ->
    resolve_env(?RAFT_CONFIG(Key), Lookup);
get_env_impl([App | SearchApps], Key, Lookup) ->
    case resolve_env(application:get_env(App, Key), Lookup) of
        undefined -> get_env_impl(SearchApps, Key, Lookup);
        Value -> Value
    end.

-spec resolve_env(Value :: {ok, dynamic()} | undefined, Lookup :: app | {table, wa_raft:table()}) ->
    {ok, Value :: dynamic()} | undefined.
resolve_env({ok, {table_overrides, TableOverrides}}, {table, Table}) ->
    case TableOverrides of
        #{Table := Value} -> {ok, Value};
        #{} -> undefined
    end;
resolve_env({ok, {table_overrides, TableOverrides, AppDefault}}, {table, Table}) ->
    {ok, maps:get(Table, TableOverrides, AppDefault)};
resolve_env(Value, _) ->
    Value.

-doc """
Get a table-scoped value from the configured application search order.

With `{table_overrides, #{Table => Value}}`, an unlisted table continues the
search. With `{table_overrides, #{Table => Value}, AppDefault}`, it uses
`AppDefault` instead. An untagged value applies to all tables in that scope.
""".
-spec get_table_env(Scope :: scope(), Table :: wa_raft:table(), Key :: atom()) -> {ok, Value :: dynamic()} | undefined.
get_table_env(Scope, Table, Key) ->
    get_env_impl(search_apps(Scope), Key, {table, Table}).

-spec get_table_env(Scope :: scope(), Table :: wa_raft:table(), Key :: atom(), Default :: Value) -> Value.
get_table_env(Scope, Table, Key, Default) ->
    case get_table_env(Scope, Table, Key) of
        {ok, Value} -> Value;
        undefined   -> Default
    end.

-spec search_apps(Scope :: scope()) -> SearchApps :: [atom()].
search_apps(Application) when is_atom(Application) ->
    case wa_raft_sup:options(Application) of
        undefined       -> [];
        RaftApplication -> RaftApplication#raft_application.config_search_apps
    end;
search_apps({Table, Partition}) ->
    case wa_raft_part_sup:options(Table, Partition) of
        undefined -> [];
        Options   -> search_apps(Options#raft_options.application)
    end;
search_apps(SearchApps) ->
    SearchApps.
