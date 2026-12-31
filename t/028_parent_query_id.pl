#!/usr/bin/env perl
# Parent query id linkage:
#   - top-level queries report parent_query_id = 0
#   - nested SPI queries report parent_query_id = outer's query_id
#   - log events captured while a nested SPI query is on the stack report
#     queryid = the running (inner) statement and parent_query_id = its
#     outer caller — catches the CaptureLogEvent off-by-one.
#     NOTE: we use RAISE WARNING for this rather than a caught ERROR.
#     emit_log_hook does not fire from errfinish for ERROR-level events
#     (errfinish PG_RE_THROWs without calling EmitErrorReport; emit_log_hook
#     only fires from PostgresMain's top-level catch, after all frames have
#     been popped — or never, for caught-in-EXCEPTION errors).  WARNING
#     goes through EmitErrorReport directly so the frame stack is intact
#     when our hook runs.
#
# Filters key off distinctive table/function names — these survive query
# normalization, where string/numeric literals get replaced with $N
# placeholders and would not.

use strict;
use warnings;
use lib 't';

use PostgreSQL::Test::Cluster;
use PostgreSQL::Test::Utils;
use Test::More;

use psch;

if (!psch_clickhouse_available()) {
    plan skip_all => 'Docker not available, skipping ClickHouse tests';
}

my $ch_check = `curl -s 'http://localhost:18123/' --data 'SELECT 1' 2>/dev/null`;
if ($ch_check !~ /^1/) {
    plan skip_all => 'ClickHouse container not running. Start with: docker compose -f docker/docker-compose.test.yml up -d';
}

psch_query_clickhouse("TRUNCATE TABLE IF EXISTS pg_stat_ch.events_raw");

my $node = psch_init_node_with_clickhouse('parent_qid',
    flush_interval_ms => 100,
    batch_max => 100,
);

# A dedicated table whose name appears verbatim in normalized query text.
$node->safe_psql('postgres', 'CREATE TABLE pqid_top_marker(x int)');

# Test 1: Top-level queries report parent_query_id = 0
subtest 'top-level parent_query_id is 0' => sub {
    psch_query_clickhouse("TRUNCATE TABLE pg_stat_ch.events_raw");
    psch_reset_stats($node);

    $node->safe_psql('postgres', 'SELECT * FROM pqid_top_marker');
    $node->safe_psql('postgres', 'SELECT count(*) FROM pqid_top_marker');
    $node->safe_psql('postgres', 'SELECT pg_stat_ch_flush()');

    my $matches = psch_wait_for_clickhouse_query(
        "SELECT count() FROM pg_stat_ch.events_raw WHERE query_text LIKE '%pqid_top_marker%'",
        sub { $_[0] >= 2 },
        10,
    );
    cmp_ok($matches, '>=', 2, 'top-level marker rows landed');

    my $nonzero_parents = psch_query_clickhouse(
        "SELECT count() FROM pg_stat_ch.events_raw "
        . "WHERE query_text LIKE '%pqid_top_marker%' AND parent_query_id != 0"
    );
    is($nonzero_parents, '0', 'top-level queries report parent_query_id = 0');
};

# Test 2: Nested SPI queries report parent_query_id matching the outer's queryid
subtest 'nested SPI parent_query_id links to outer' => sub {
    psch_query_clickhouse("TRUNCATE TABLE pg_stat_ch.events_raw");
    psch_reset_stats($node);

    $node->safe_psql('postgres', q{
        CREATE TABLE pqid_inner_marker(x int);
        INSERT INTO pqid_inner_marker VALUES (1);
        CREATE FUNCTION pqid_outer_caller() RETURNS int
        LANGUAGE plpgsql AS $$
        DECLARE v int;
        BEGIN
            SELECT x INTO v FROM pqid_inner_marker;
            RETURN v;
        END$$;
    });

    # Flush and wait before truncating: the setup DDL above (its CREATE
    # TABLE/INSERT text, and CREATE FUNCTION's body, all mention
    # pqid_inner_marker) is still sitting in the queue at this point.
    # pg_stat_ch_flush() only signals the bgworker and returns immediately —
    # it does not wait for the export to land — so we poll ClickHouse for
    # the 3 setup statements before truncating. Without this, they'd land
    # only when the flush below fires, after the truncate, and pollute the
    # parent_query_id=0 counts we check next.
    $node->safe_psql('postgres', 'SELECT pg_stat_ch_flush()');
    my $setup_landed = psch_wait_for_clickhouse_query(
        "SELECT count() FROM pg_stat_ch.events_raw WHERE query_text LIKE '%pqid_inner_marker%'",
        sub { $_[0] >= 3 },
        10,
    );
    cmp_ok($setup_landed, '>=', 3, 'setup rows landed') or return;

    psch_query_clickhouse("TRUNCATE TABLE pg_stat_ch.events_raw");
    psch_reset_stats($node);

    $node->safe_psql('postgres', 'SELECT pqid_outer_caller()');
    $node->safe_psql('postgres', 'SELECT pg_stat_ch_flush()');

    # Wait for both rows.
    psch_wait_for_clickhouse_query(
        "SELECT count() FROM pg_stat_ch.events_raw "
        . "WHERE query_text LIKE '%pqid_outer_caller%' OR query_text LIKE '%pqid_inner_marker%'",
        sub { $_[0] >= 2 },
        10,
    );

    # Self-join: inner row's parent_query_id must equal outer row's query_id.
    my $linked = psch_query_clickhouse(q{
        SELECT count() FROM pg_stat_ch.events_raw inner_q
        JOIN pg_stat_ch.events_raw outer_q
          ON inner_q.parent_query_id = outer_q.query_id
        WHERE inner_q.query_text LIKE '%pqid_inner_marker%'
          AND outer_q.query_text LIKE '%pqid_outer_caller%'
    });
    cmp_ok($linked, '>=', 1, 'nested SPI parent_query_id matches outer query_id');

    my $orphan = psch_query_clickhouse(
        "SELECT count() FROM pg_stat_ch.events_raw "
        . "WHERE query_text LIKE '%pqid_inner_marker%' AND parent_query_id = 0"
    );
    is($orphan, '0', 'nested SPI query is not reported as top-level');

    my $outer_self = psch_query_clickhouse(
        "SELECT count() FROM pg_stat_ch.events_raw "
        . "WHERE query_text LIKE '%pqid_outer_caller%' AND parent_query_id != 0"
    );
    is($outer_self, '0', 'outer call still reports parent_query_id = 0');
};

# Test 3: Log event captured inside a nested SPI query.
#   queryid         = the running (nested) query's id
#   parent_query_id = the outer caller's id
# Catches the CaptureLogEvent off-by-one — the old code read the wrong
# slot and would have attributed the warning to the outer caller (or
# emitted query_id = 0) instead of the inner SPI statement.
subtest 'log event inside nested SPI links queryid -> outer' => sub {
    $node->safe_psql('postgres', q{
        CREATE TABLE pqid_warn_tbl(x int);
        INSERT INTO pqid_warn_tbl VALUES (1);
        CREATE FUNCTION pqid_emit_warn(x int) RETURNS int
        LANGUAGE plpgsql AS $$
        BEGIN
            RAISE WARNING 'pqid_warn_marker' USING ERRCODE = '01001';
            RETURN x;
        END$$;
        CREATE FUNCTION pqid_warn_outer() RETURNS int
        LANGUAGE plpgsql AS $$
        DECLARE v int;
        BEGIN
            SELECT pqid_emit_warn(x) INTO v FROM pqid_warn_tbl;
            RETURN v;
        END$$;
    });

    # See the matching comment in the subtest above: flush and wait so the
    # setup DDL (4 statements, all containing pqid_warn_)
    # actually lands in ClickHouse before the truncate below, rather than
    # racing it.
    $node->safe_psql('postgres', 'SELECT pg_stat_ch_flush()');
    my $setup_landed = psch_wait_for_clickhouse_query(
        "SELECT count() FROM pg_stat_ch.events_raw WHERE query_text LIKE '%pqid_warn_%'",
        sub { $_[0] >= 4 },
        10,
    );
    cmp_ok($setup_landed, '>=', 4, 'setup rows landed') or return;

    psch_query_clickhouse("TRUNCATE TABLE pg_stat_ch.events_raw");
    psch_reset_stats($node);

    $node->safe_psql('postgres', 'SELECT pqid_warn_outer()');
    $node->safe_psql('postgres', 'SELECT pg_stat_ch_flush()');

    # The log event itself carries no query text (CaptureLogEvent leaves
    # query empty) — identify it via db_operation=UNKNOWN + err_sqlstate=01001
    # (our RAISE WARNING's custom code).
    psch_wait_for_clickhouse_query(
        "SELECT count() FROM pg_stat_ch.events_raw "
        . "WHERE db_operation = 'UNKNOWN' AND err_sqlstate = '01001'",
        sub { $_[0] >= 1 },
        10,
    );

    # parent_query_id of the warning must equal the outer caller's query_id.
    my $warn_to_outer = psch_query_clickhouse(q{
        SELECT count() FROM pg_stat_ch.events_raw warn_q
        JOIN pg_stat_ch.events_raw outer_q
          ON warn_q.parent_query_id = outer_q.query_id
        WHERE warn_q.db_operation = 'UNKNOWN'
          AND warn_q.err_sqlstate = '01001'
          AND outer_q.query_text LIKE '%pqid_warn_outer%'
    });
    cmp_ok($warn_to_outer, '>=', 1,
        'warning log event: parent_query_id = outer caller');

    # query_id of the warning must equal the inner SPI statement's query_id
    # (the running query), NOT the outer caller's query_id.
    my $warn_to_inner = psch_query_clickhouse(q{
        SELECT count() FROM pg_stat_ch.events_raw warn_q
        JOIN pg_stat_ch.events_raw inner_q
          ON warn_q.query_id = inner_q.query_id
        WHERE warn_q.db_operation = 'UNKNOWN'
          AND warn_q.err_sqlstate = '01001'
          AND inner_q.query_text LIKE '%pqid_emit_warn%'
    });
    cmp_ok($warn_to_inner, '>=', 1,
        'warning log event: query_id = inner SPI statement (the running query)');

    # And those two must NOT be equal — running query is the child, parent
    # is its caller.
    my $self_parent = psch_query_clickhouse(
        "SELECT count() FROM pg_stat_ch.events_raw "
        . "WHERE db_operation = 'UNKNOWN' AND err_sqlstate = '01001' "
        . "  AND query_id = parent_query_id AND query_id != 0"
    );
    is($self_parent, '0',
        'log event query_id and parent_query_id are distinct (no self-parent)');
};

subtest 'db_app_user_1m excludes nested queries but keeps their warnings' => sub {
    psch_query_clickhouse("TRUNCATE TABLE pg_stat_ch.db_app_user_1m");

    $node->safe_psql('postgres', q{
        SET application_name = 'pqid_view';
        SELECT pqid_warn_outer();
        SELECT pg_stat_ch_flush();
    });

    my $landed = psch_wait_for_clickhouse_query(
        "SELECT count() FROM pg_stat_ch.events_raw WHERE app = 'pqid_view' "
        . "AND query_text LIKE '%pqid_warn_outer%'",
        sub { $_[0] >= 1 },
        10,
    );
    cmp_ok($landed, '>=', 1, 'events landed') or return;

    my $nested = psch_query_clickhouse(
        "SELECT count() FROM pg_stat_ch.events_raw "
        . "WHERE app = 'pqid_view' AND parent_query_id != 0 AND err_elevel = 0");
    cmp_ok($nested, '>=', 1, 'nested query is in events_raw');

    my $expected = psch_query_clickhouse(
        "SELECT count(), sum(duration_us), countIf(err_elevel > 0) FROM pg_stat_ch.events_raw "
        . "WHERE app = 'pqid_view' AND (parent_query_id = 0 OR err_elevel > 0)");
    like($expected, qr/\t1$/, 'nested warning is in events_raw');
    is(psch_query_clickhouse(
        "SELECT countMerge(calls_state), sumMerge(duration_sum_state), sumMerge(errors_sum_state) "
        . "FROM pg_stat_ch.db_app_user_1m WHERE app = 'pqid_view'"),
        $expected, 'view matches top-level queries plus log events');
};

# Cursors stay open across statements, and may never reach ExecutorEnd
subtest 'open cursor does not become parent of later queries' => sub {
    $node->safe_psql('postgres', q{
        CREATE TABLE pqid_cursor_tbl AS SELECT generate_series(1, 10) AS x;
        CREATE TABLE pqid_during_tbl(x int);
        CREATE TABLE pqid_after_tbl(x int);
        CREATE TABLE pqid_deep_tbl(x int);
        CREATE FUNCTION pqid_recurse(n int) RETURNS int LANGUAGE plpgsql AS $$
        BEGIN
            IF n = 0 THEN RETURN (SELECT count(*) FROM pqid_deep_tbl); END IF;
            RETURN (SELECT pqid_recurse(n - 1));
        END$$;
    });
    $node->safe_psql('postgres', q{
        BEGIN;
        DECLARE c CURSOR FOR SELECT x FROM pqid_cursor_tbl;
        FETCH 1 FROM c;
        SELECT x FROM pqid_during_tbl;
        SELECT count(*) AS pqid_burn FROM generate_series(1, 2000000);
        CLOSE c;
        COMMIT;
        BEGIN;
        DECLARE c CURSOR FOR SELECT x FROM pqid_cursor_tbl;
        FETCH 1 FROM c;
        ROLLBACK;
        SELECT x FROM pqid_after_tbl;
        SELECT pqid_recurse(20);
        SELECT pg_stat_ch_flush();
    });

    my $landed = psch_wait_for_clickhouse_query(
        "SELECT count() FROM pg_stat_ch.events_raw "
        . "WHERE query_text LIKE '%pqid_recurse(\$%' AND parent_query_id = 0",
        sub { $_[0] >= 1 },
        10,
    );
    cmp_ok($landed, '>=', 1, 'events landed');

    for my $tbl ('pqid_during_tbl', 'pqid_after_tbl') {
        is(psch_query_clickhouse(
            "SELECT count(), countIf(parent_query_id != 0) FROM pg_stat_ch.events_raw "
            . "WHERE query_text LIKE 'SELECT x FROM $tbl%'"),
            "1\t0", "$tbl query is top-level");
    }

    is(psch_query_clickhouse(q{
        SELECT count() FROM pg_stat_ch.events_raw cur
        JOIN (SELECT DISTINCT query_id FROM pg_stat_ch.events_raw
              WHERE db_operation = 'UTILITY' AND query_text LIKE 'DECLARE c%') decl
          ON cur.parent_query_id = decl.query_id
        WHERE cur.db_operation = 'SELECT'
    }), '1', 'only closed cursor query has DECLARE as parent');

    my ($cursor_cpu, $burn_cpu) = split /\t/, psch_query_clickhouse(q{
        SELECT sumIf(cpu_user_time_us + cpu_sys_time_us, parent_query_id IN (
                   SELECT query_id FROM pg_stat_ch.events_raw
                   WHERE db_operation = 'UTILITY' AND query_text LIKE 'DECLARE c%')),
               sumIf(cpu_user_time_us + cpu_sys_time_us, query_text LIKE '%pqid_burn%')
        FROM pg_stat_ch.events_raw WHERE db_operation = 'SELECT'
    });
    cmp_ok($burn_cpu, '>', 0, 'query run while cursor is open uses CPU');
    cmp_ok($cursor_cpu, '<', $burn_cpu / 2, 'cursor CPU excludes queries run between fetches');

    is(psch_query_clickhouse(
        "SELECT count(), countIf(parent_query_id = 0) FROM pg_stat_ch.events_raw "
        . "WHERE db_operation = 'SELECT' AND query_text LIKE '%pqid_deep_tbl%'"),
        "1\t0", 'deeply nested query keeps its parent');
};

$node->stop();
done_testing();
