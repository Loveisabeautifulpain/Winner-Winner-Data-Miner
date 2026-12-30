-- Serving layer (TASK-010). Every statement can run again on the same layout.
--
-- serving     canonical data: batch snapshots, path A and all views for readers
-- simulation  path B only. Its writer role has no write privilege on serving.
-- collection  final results of the collector runs, by snapshot (TASK-011). Readers
--             only see them as counts in serving.overview_runs.
--
-- The roles cannot log in. Grant exactly one of them to the login of a process.

DO $$
DECLARE name text;
BEGIN
    PERFORM pg_advisory_xact_lock(hashtext('wwdm serving layout'));
    FOREACH name IN ARRAY ARRAY['wwdm_canonical', 'wwdm_simulation', 'wwdm_reader'] LOOP
        BEGIN
            EXECUTE format('CREATE ROLE %I NOLOGIN', name);
        EXCEPTION WHEN duplicate_object OR unique_violation THEN
            NULL;
        END;
    END LOOP;
END $$;

CREATE SCHEMA IF NOT EXISTS serving;
CREATE SCHEMA IF NOT EXISTS simulation;
CREATE SCHEMA IF NOT EXISTS collection;

CREATE TABLE IF NOT EXISTS serving.layout (version integer PRIMARY KEY);
INSERT INTO serving.layout SELECT 1 WHERE NOT EXISTS (SELECT 1 FROM serving.layout);

-- Batch snapshots. Rows of a load never change once its transaction commits.

CREATE TABLE IF NOT EXISTS serving.snapshots (
    load_id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    snapshot_id text NOT NULL,
    metric_version text NOT NULL,
    definition text NOT NULL,       -- rules of a hit and a kill
    batch_id text,
    content_sha256 text NOT NULL,
    match_count bigint NOT NULL,
    loaded_at timestamptz NOT NULL DEFAULT now(),
    UNIQUE (snapshot_id, metric_version));

-- One row. Publishing locks it, compares generation and moves load_id.
CREATE TABLE IF NOT EXISTS serving.active_snapshot (
    singleton boolean PRIMARY KEY DEFAULT true CHECK (singleton),
    load_id bigint REFERENCES serving.snapshots,
    generation bigint NOT NULL,
    published_at timestamptz);
INSERT INTO serving.active_snapshot (generation) VALUES (0) ON CONFLICT DO NOTHING;

-- Times are UTC text with the source precision. end_key compares exactly.
CREATE TABLE IF NOT EXISTS serving.coverage (
    load_id bigint NOT NULL REFERENCES serving.snapshots,
    shard text NOT NULL, match_id text NOT NULL, revision text NOT NULL,
    source_type text NOT NULL, tournament_id text,
    map text NOT NULL, mode text NOT NULL, roster_valid boolean NOT NULL,
    match_date date, start_at text, end_at text, end_key text COLLATE "C",
    duration_s double precision, source_bytes bigint,
    PRIMARY KEY (load_id, shard, match_id));

CREATE TABLE IF NOT EXISTS serving.contributions (
    load_id bigint NOT NULL, shard text NOT NULL, match_id text NOT NULL,
    phase text NOT NULL, metric text NOT NULL,
    dimension text NOT NULL, subdimension text NOT NULL,
    n bigint, value numeric, status text NOT NULL, reason text,
    PRIMARY KEY (load_id, shard, match_id, metric, phase, dimension, subdimension),
    FOREIGN KEY (load_id, shard, match_id) REFERENCES serving.coverage);

CREATE TABLE IF NOT EXISTS serving.participants (
    load_id bigint NOT NULL, shard text NOT NULL, match_id text NOT NULL,
    participant_id text NOT NULL, player_key text, team_id text,
    kind text NOT NULL, survival_s double precision,
    PRIMARY KEY (load_id, shard, match_id, participant_id),
    FOREIGN KEY (load_id, shard, match_id) REFERENCES serving.coverage);

CREATE TABLE IF NOT EXISTS serving.teams (
    load_id bigint NOT NULL, shard text NOT NULL, match_id text NOT NULL,
    team_id text NOT NULL, rank integer,
    PRIMARY KEY (load_id, shard, match_id, team_id),
    FOREIGN KEY (load_id, shard, match_id) REFERENCES serving.coverage);

CREATE TABLE IF NOT EXISTS serving.quality (
    load_id bigint NOT NULL, shard text NOT NULL, match_id text NOT NULL,
    feature text NOT NULL, event_type text NOT NULL, eligible boolean NOT NULL,
    reason text, input_count bigint NOT NULL, accepted_count bigint NOT NULL,
    rejected_count bigint NOT NULL,
    PRIMARY KEY (load_id, shard, match_id, feature, event_type),
    FOREIGN KEY (load_id, shard, match_id) REFERENCES serving.coverage);

-- Matches of the input that have no usable data. One that the snapshot before
-- covered keeps its old rows: it is copied to coverage as well and is pending.
CREATE TABLE IF NOT EXISTS serving.failed_matches (
    load_id bigint NOT NULL REFERENCES serving.snapshots,
    shard text NOT NULL, match_id text NOT NULL,
    stage text NOT NULL, reason text NOT NULL,
    PRIMARY KEY (load_id, shard, match_id));

-- Timeline of the baseline. Seconds are relative to the start of the match.
CREATE TABLE IF NOT EXISTS serving.phases (
    load_id bigint NOT NULL, shard text NOT NULL, match_id text NOT NULL,
    phase text NOT NULL, begin_s numeric NOT NULL, end_s numeric NOT NULL,
    PRIMARY KEY (load_id, shard, match_id, phase),
    FOREIGN KEY (load_id, shard, match_id) REFERENCES serving.coverage);

CREATE TABLE IF NOT EXISTS serving.combat_facts (
    load_id bigint NOT NULL, shard text NOT NULL, match_id text NOT NULL,
    event_index bigint NOT NULL, kind text NOT NULL CHECK (kind IN ('hit', 'kill')),
    elapsed_s numeric NOT NULL, phase text NOT NULL, team text NOT NULL,
    damage numeric,
    PRIMARY KEY (load_id, shard, match_id, event_index),
    FOREIGN KEY (load_id, shard, match_id) REFERENCES serving.coverage);

-- Runs of the collector that belong to a snapshot. A run without results is valid
-- and has no complete match. A snapshot without runs has no information about them.

CREATE TABLE IF NOT EXISTS collection.runs (
    load_id bigint NOT NULL REFERENCES serving.snapshots,
    run_id text NOT NULL, content_sha256 text NOT NULL,
    loaded_at timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (load_id, run_id));

CREATE TABLE IF NOT EXISTS collection.run_results (
    load_id bigint NOT NULL, run_id text NOT NULL,
    shard text NOT NULL, match_id text NOT NULL,
    outcome text NOT NULL
        CHECK (outcome IN ('complete', 'skipped', 'failed', 'pending')),
    PRIMARY KEY (load_id, run_id, shard, match_id),
    FOREIGN KEY (load_id, run_id) REFERENCES collection.runs);

-- Path A. A revision has contributions once it was complete.

CREATE TABLE IF NOT EXISTS serving.run_status (
    shard text NOT NULL, match_id text NOT NULL, revision text NOT NULL,
    seq bigint GENERATED ALWAYS AS IDENTITY, -- order of first sight, never changes
    status text, reason text, truncated boolean, version integer,
    event_count bigint, synced_at timestamptz,
    published_sha256 text,                   -- null until contributions exist
    published_at timestamptz,
    snapshot_id text, metric_version text, source_type text, tournament_id text,
    map text, mode text, roster_valid boolean, match_date date,
    PRIMARY KEY (shard, match_id, revision));

CREATE TABLE IF NOT EXISTS serving.recent_contributions (
    shard text NOT NULL, match_id text NOT NULL, revision text NOT NULL,
    phase text NOT NULL, metric text NOT NULL, dimension text NOT NULL,
    n bigint NOT NULL, value numeric,
    PRIMARY KEY (shard, match_id, revision, metric, phase, dimension),
    FOREIGN KEY (shard, match_id, revision) REFERENCES serving.run_status);

CREATE TABLE IF NOT EXISTS serving.event_ledger (
    shard text NOT NULL, match_id text NOT NULL, revision text NOT NULL,
    event_index bigint NOT NULL, event_type text NOT NULL,
    event_time text NOT NULL, digest text NOT NULL,
    PRIMARY KEY (shard, match_id, revision, event_index),
    FOREIGN KEY (shard, match_id, revision) REFERENCES serving.run_status);

-- Path B

CREATE TABLE IF NOT EXISTS simulation.sessions (
    simulation_id text NOT NULL CHECK (simulation_id <> ''),
    shard text NOT NULL, match_id text NOT NULL, revision text NOT NULL,
    snapshot_id text, metric_version text, definition text,
    source_type text, tournament_id text, map text, mode text,
    roster_valid boolean,
    status text, reason text, truncated boolean, version integer,
    event_count bigint, playback_speed double precision,
    start_at text, start_key text COLLATE "C", last_event_at text,
    elapsed_s numeric, phase text, phase_s numeric, window_s numeric,
    hits bigint, kills bigint, damage numeric, window_hits bigint,
    alive integer, alive_teams integer, alive_reason text, teams text[],
    last_ingestion_at text, topic_lag bigint,
    state_sha256 text, synced_at timestamptz,
    baseline_load_id bigint REFERENCES serving.snapshots, -- pinned cutoff
    baseline_min_matches integer CHECK (baseline_min_matches > 0),
    PRIMARY KEY (simulation_id, shard, match_id));

CREATE TABLE IF NOT EXISTS simulation.contributions (
    simulation_id text NOT NULL, shard text NOT NULL, match_id text NOT NULL,
    window_index bigint NOT NULL, phase text NOT NULL, metric text NOT NULL,
    dimension text NOT NULL, n bigint NOT NULL, value numeric,
    PRIMARY KEY (simulation_id, shard, match_id, window_index, phase, metric,
                 dimension),
    FOREIGN KEY (simulation_id, shard, match_id) REFERENCES simulation.sessions);

CREATE TABLE IF NOT EXISTS simulation.event_ledger (
    simulation_id text NOT NULL, shard text NOT NULL, match_id text NOT NULL,
    event_index bigint NOT NULL, position bigint NOT NULL, -- by time, then index
    event_type text NOT NULL, event_time text NOT NULL, digest text NOT NULL,
    elapsed_s numeric, phase text NOT NULL, kind text, team text,
    victim_team text, damage numeric,
    PRIMARY KEY (simulation_id, shard, match_id, event_index),
    FOREIGN KEY (simulation_id, shard, match_id) REFERENCES simulation.sessions);

-- Canonical views

CREATE OR REPLACE VIEW serving.current_snapshot AS
SELECT a.generation, a.published_at, a.load_id, s.snapshot_id, s.metric_version,
       s.definition, s.batch_id, s.match_count
FROM serving.active_snapshot a LEFT JOIN serving.snapshots s USING (load_id);

CREATE OR REPLACE VIEW serving.historical AS
SELECT 'historical'::text AS layer, a.generation, a.snapshot_id, a.metric_version,
       c.source_type, c.tournament_id, c.shard, c.match_id, c.revision,
       c.map, c.mode, c.match_date, c.roster_valid,
       x.phase, x.metric, x.dimension, x.subdimension, x.n, x.value,
       x.status, x.reason
FROM serving.current_snapshot a
JOIN serving.coverage c USING (load_id)
JOIN serving.contributions x USING (load_id, shard, match_id);

-- The newest complete revision of every match that the snapshot does not cover.
CREATE OR REPLACE VIEW serving.recent AS
SELECT 'recent'::text AS layer, a.generation, r.snapshot_id, r.metric_version,
       r.source_type, r.tournament_id, r.shard, r.match_id, r.revision,
       r.map, r.mode, r.match_date, r.roster_valid,
       x.phase, x.metric, x.dimension, '*'::text AS subdimension, x.n, x.value,
       'available'::text AS status, NULL::text AS reason
FROM serving.active_snapshot a
CROSS JOIN (
    SELECT DISTINCT ON (shard, match_id) * FROM serving.run_status
    WHERE published_sha256 IS NOT NULL
    ORDER BY shard, match_id, seq DESC) r
JOIN serving.recent_contributions x USING (shard, match_id, revision)
WHERE NOT EXISTS (
    SELECT 1 FROM serving.coverage c
    WHERE c.load_id = a.load_id AND c.shard = r.shard AND c.match_id = r.match_id);

-- Only metrics that both paths define in the same way.
CREATE OR REPLACE VIEW serving.unified AS
SELECT * FROM serving.historical
WHERE metric IN ('matches', 'team_damage', 'team_kills') AND status = 'available'
UNION ALL
SELECT * FROM serving.recent;

CREATE OR REPLACE VIEW serving.unified_totals AS
SELECT generation, source_type, tournament_id, shard, map, mode, match_count,
       eligible_count, match_count - eligible_count AS missing_count,
       CASE WHEN eligible_count > 0 THEN hits END AS hits,
       CASE WHEN eligible_count > 0 THEN kills END AS kills,
       CASE WHEN eligible_count > 0 THEN damage END AS damage
FROM (
    SELECT generation, source_type, tournament_id, shard, map, mode,
           count(DISTINCT match_id) AS match_count,
           count(DISTINCT match_id) FILTER (WHERE roster_valid) AS eligible_count,
           coalesce(sum(n) FILTER (WHERE metric = 'team_damage'), 0) AS hits,
           coalesce(sum(n) FILTER (WHERE metric = 'team_kills'), 0) AS kills,
           coalesce(sum(value) FILTER (WHERE metric = 'team_damage'), 0) AS damage
    FROM serving.unified
    GROUP BY generation, source_type, tournament_id, shard, map, mode) t;

-- Covered matches whose newest revision on path A was not computed yet, or that
-- failed in the active snapshot. The old revision stays in unified until a snapshot
-- covers the new one. A failure without a new revision on path A has the status
-- "failed" and no pending_revision.
CREATE OR REPLACE VIEW serving.pending AS
SELECT a.generation, c.shard, c.match_id, c.revision AS covered_revision,
       r.revision AS pending_revision,
       CASE WHEN r.revision IS NULL THEN 'failed' ELSE r.status END AS pending_status
FROM serving.active_snapshot a
JOIN serving.coverage c USING (load_id)
LEFT JOIN (
    SELECT DISTINCT ON (shard, match_id) shard, match_id, revision, status
    FROM serving.run_status ORDER BY shard, match_id, seq DESC) r
    ON r.shard = c.shard AND r.match_id = c.match_id AND NOT EXISTS (
        SELECT 1 FROM serving.coverage o
        WHERE o.shard = r.shard AND o.match_id = r.match_id
            AND o.revision = r.revision AND o.load_id <= a.load_id)
WHERE r.revision IS NOT NULL OR EXISTS (
    SELECT 1 FROM serving.failed_matches f
    WHERE f.load_id = c.load_id AND f.shard = c.shard AND f.match_id = c.match_id);

-- Data Overview. A match has one date, map, mode and source, so match counts of
-- these cohorts can be added. Distinct players cannot: count them after filtering
-- overview_participants by (shard, player_key).

CREATE OR REPLACE VIEW serving.overview AS
SELECT a.generation, a.snapshot_id, a.metric_version, c.source_type,
       c.tournament_id, c.shard, c.map, c.mode, c.match_date,
       count(*) AS match_count,
       count(*) FILTER (WHERE c.roster_valid) AS roster_valid_count,
       sum(q.events)::bigint AS event_index_count,
       sum(c.source_bytes)::bigint AS source_bytes,
       sum(p.total)::bigint AS participant_count,
       sum(p.missing_key)::bigint AS missing_player_key,
       sum(p.human)::bigint AS human_count, sum(p.bot)::bigint AS bot_count,
       sum(p.unknown)::bigint AS unknown_kind_count,
       count(c.source_bytes) AS source_bytes_count -- matches with a known size
FROM serving.current_snapshot a
JOIN serving.coverage c USING (load_id)
CROSS JOIN LATERAL (
    SELECT sum(input_count) AS events FROM serving.quality q
    WHERE q.load_id = c.load_id AND q.shard = c.shard
        AND q.match_id = c.match_id AND q.feature = 'event') q
CROSS JOIN LATERAL (
    SELECT count(*) AS total,
           count(*) FILTER (WHERE player_key IS NULL) AS missing_key,
           count(*) FILTER (WHERE kind = 'human') AS human,
           count(*) FILTER (WHERE kind = 'bot') AS bot,
           count(*) FILTER (WHERE kind NOT IN ('human', 'bot')) AS unknown
    FROM serving.participants p
    WHERE p.load_id = c.load_id AND p.shard = c.shard
        AND p.match_id = c.match_id) p
GROUP BY a.generation, a.snapshot_id, a.metric_version, c.source_type,
         c.tournament_id, c.shard, c.map, c.mode, c.match_date;

CREATE OR REPLACE VIEW serving.overview_participants AS
SELECT a.generation, a.snapshot_id, c.source_type, c.tournament_id, c.shard,
       c.match_id, c.map, c.mode, c.match_date, p.player_key, p.team_id, p.kind,
       p.survival_s
FROM serving.current_snapshot a
JOIN serving.coverage c USING (load_id)
JOIN serving.participants p USING (load_id, shard, match_id);

-- "event" rows count raw indices by event type. Other features count values.
CREATE OR REPLACE VIEW serving.overview_quality AS
SELECT a.generation, a.snapshot_id, c.source_type, c.tournament_id, c.shard,
       c.match_id, c.map, c.mode, c.match_date, q.feature, q.event_type,
       q.eligible, q.reason, q.input_count, q.accepted_count, q.rejected_count,
       q.accepted_count::numeric / NULLIF(q.input_count, 0) AS accepted_rate
FROM serving.current_snapshot a
JOIN serving.coverage c USING (load_id)
JOIN serving.quality q USING (load_id, shard, match_id);

-- Complete results by run. Every run has a row for every cohort of the snapshot, so
-- the sum over any filter is 0 for a run without complete matches there. Without
-- runs, run_id and the counts are null and reason says why. A match counts once in
-- each run that completed it: never add these counts to match_count of overview.
-- uncovered_complete_count belongs to the whole run and repeats in all its rows. It
-- has the complete matches that the snapshot does not cover, whose map is not known.
CREATE OR REPLACE VIEW serving.overview_runs AS
SELECT a.generation, a.snapshot_id, a.metric_version, r.run_id, c.source_type,
       c.tournament_id, c.shard, c.map, c.mode, c.match_date,
       CASE WHEN r.run_id IS NOT NULL THEN count(x.match_id) END AS complete_count,
       r.uncovered_complete_count,
       CASE WHEN r.run_id IS NULL THEN 'run_results_missing' END AS reason
FROM serving.current_snapshot a
JOIN serving.coverage c ON c.load_id = a.load_id
LEFT JOIN (
    SELECT u.load_id, u.run_id, count(y.match_id) AS uncovered_complete_count
    FROM collection.runs u
    LEFT JOIN (
        SELECT * FROM collection.run_results t
        WHERE t.outcome = 'complete' AND NOT EXISTS (
            SELECT 1 FROM serving.coverage k
            WHERE k.load_id = t.load_id AND k.shard = t.shard
                AND k.match_id = t.match_id)) y
        ON y.load_id = u.load_id AND y.run_id = u.run_id
    GROUP BY u.load_id, u.run_id) r ON r.load_id = a.load_id
LEFT JOIN collection.run_results x ON x.load_id = c.load_id AND x.run_id = r.run_id
    AND x.shard = c.shard AND x.match_id = c.match_id AND x.outcome = 'complete'
GROUP BY a.generation, a.snapshot_id, a.metric_version, r.run_id,
         r.uncovered_complete_count, c.source_type, c.tournament_id, c.shard, c.map,
         c.mode, c.match_date;

CREATE OR REPLACE VIEW serving.overview_failures AS
SELECT a.generation, a.snapshot_id, f.shard, f.match_id, f.stage, f.reason
FROM serving.current_snapshot a JOIN serving.failed_matches f USING (load_id);

-- Historical Analytics. The level "*" is the total over phases. Do not add it to
-- others, and recompute shares from the counts when several rows are combined.

CREATE OR REPLACE VIEW serving.history_levels AS
SELECT h.*, g.level
FROM serving.historical h
CROSS JOIN LATERAL (
    SELECT DISTINCT v.level FROM (VALUES (h.phase), ('*')) v (level)) g
WHERE h.status = 'available';

CREATE OR REPLACE VIEW serving.history_combat AS
SELECT generation, snapshot_id, metric_version, source_type, tournament_id, shard,
       map, mode, match_date, phase, match_count, eligible_count,
       match_count - eligible_count AS missing_count,
       CASE WHEN eligible_count > 0 THEN hits END AS hits,
       CASE WHEN eligible_count > 0 THEN kills END AS kills,
       CASE WHEN eligible_count > 0 THEN damage END AS damage,
       damage / NULLIF(hits, 0) AS damage_per_hit,
       unusable_hits, observed_hits, observed_s,
       observed_hits * 60 / NULLIF(observed_s, 0) AS hits_per_minute
FROM (
    SELECT generation, snapshot_id, metric_version, source_type, tournament_id,
           shard, map, mode, match_date, level AS phase,
           count(DISTINCT match_id) AS match_count,
           count(DISTINCT match_id) FILTER (WHERE roster_valid) AS eligible_count,
           coalesce(sum(n) FILTER (WHERE metric = 'team_damage'), 0) AS hits,
           coalesce(sum(n) FILTER (WHERE metric = 'team_kills'), 0) AS kills,
           coalesce(sum(value) FILTER (WHERE metric = 'team_damage'), 0) AS damage,
           coalesce(sum(n) FILTER (WHERE metric = 'combat_hits'
               AND dimension = 'missing'), 0) AS unusable_hits,
           coalesce(sum(n) FILTER (WHERE metric = 'combat_density'
               AND dimension = 'observed' AND roster_valid), 0) AS observed_hits,
           sum(value) FILTER (WHERE metric = 'combat_density'
               AND dimension = 'observed' AND roster_valid) AS observed_s
    FROM serving.history_levels
    WHERE metric IN ('matches', 'team_damage', 'team_kills', 'combat_hits',
                     'combat_density')
    GROUP BY generation, snapshot_id, metric_version, source_type, tournament_id,
             shard, map, mode, match_date, level) t;

CREATE OR REPLACE VIEW serving.history_weapons AS
SELECT t.*,
       CASE WHEN weapon_id <> 'unknown'
            THEN hits / NULLIF(known_hits, 0) END AS hit_share,
       CASE WHEN weapon_id <> 'unknown'
            THEN kills / NULLIF(known_kills, 0) END AS kill_share
FROM (
    SELECT s.*,
           coalesce(sum(hits) FILTER (WHERE weapon_id <> 'unknown') OVER cohort, 0)
               AS known_hits,
           coalesce(sum(kills) FILTER (WHERE weapon_id <> 'unknown') OVER cohort, 0)
               AS known_kills
    FROM (
        SELECT generation, snapshot_id, metric_version, source_type, tournament_id,
               shard, map, mode, match_date, level AS phase,
               dimension AS weapon_id, count(DISTINCT match_id) AS match_count,
               coalesce(sum(n) FILTER (WHERE metric = 'weapon_hits'), 0) AS hits,
               coalesce(sum(n) FILTER (WHERE metric = 'weapon_kills'), 0) AS kills,
               coalesce(sum(value) FILTER (WHERE metric = 'weapon_hits'), 0)
                   AS damage
        FROM serving.history_levels
        WHERE metric IN ('weapon_hits', 'weapon_kills')
        GROUP BY generation, snapshot_id, metric_version, source_type,
                 tournament_id, shard, map, mode, match_date, level, dimension) s
    WINDOW cohort AS (PARTITION BY generation, snapshot_id, metric_version,
                      source_type, tournament_id, shard, map, mode, match_date,
                      phase)) t;

-- Histograms and locations. average is points per hit, or seconds for survival.
CREATE OR REPLACE VIEW serving.history_distribution AS
SELECT t.*, value / NULLIF(n, 0) AS average,
       CASE WHEN dimension <> 'unknown'
            THEN n / NULLIF(known_n, 0) END AS share
FROM (
    SELECT s.*, coalesce(sum(n) FILTER (WHERE dimension <> 'unknown') OVER cohort, 0)
               AS known_n
    FROM (
        SELECT generation, snapshot_id, metric_version, source_type, tournament_id,
               shard, map, mode, match_date, level AS phase, metric, dimension,
               count(DISTINCT match_id) AS match_count, sum(n) AS n,
               sum(value) AS value
        FROM serving.history_levels
        WHERE metric IN ('survival', 'damage_histogram', 'damage_by_distance',
                         'hits_by_kind', 'kill_location', 'death_location')
        GROUP BY generation, snapshot_id, metric_version, source_type,
                 tournament_id, shard, map, mode, match_date, level, metric,
                 dimension) s
    WINDOW cohort AS (PARTITION BY generation, snapshot_id, metric_version,
                      source_type, tournament_id, shard, map, mode, match_date,
                      phase, metric)) t;

-- Tournament Analytics. No row means that no verified link exists.
CREATE OR REPLACE VIEW serving.tournament AS
SELECT a.generation, a.snapshot_id, a.metric_version, c.tournament_id, c.shard,
       c.match_id, c.map, c.mode, c.match_date, t.team_id, t.rank,
       CASE WHEN c.roster_valid THEN x.kills END AS kills,
       CASE WHEN c.roster_valid THEN x.damage END AS damage
FROM serving.current_snapshot a
JOIN serving.coverage c USING (load_id)
JOIN serving.teams t USING (load_id, shard, match_id)
CROSS JOIN LATERAL (
    SELECT coalesce(sum(n) FILTER (WHERE metric = 'team_kills'), 0) AS kills,
           coalesce(sum(value) FILTER (WHERE metric = 'team_damage'), 0) AS damage
    FROM serving.contributions x
    WHERE x.load_id = c.load_id AND x.shard = c.shard
        AND x.match_id = c.match_id AND x.dimension = t.team_id
        AND x.metric IN ('team_kills', 'team_damage')) x
WHERE c.source_type = 'tournament' AND c.tournament_id IS NOT NULL;

-- Live Tournament Analytics. The baseline has the matches of the pinned snapshot
-- that ended before the start of this one, with the same map and mode, and were
-- observed up to the same second of the same phase. Its values count what had
-- happened up to that moment. They are null whenever baseline_reason is not.
-- If a match left the phase at exactly that second, only facts before the marker by
-- index count. Facts have the phase by time and index, so at the end of a span those
-- of another phase are after the marker. A span without length has no next marker,
-- and other phases at its second are earlier ones.
-- The window rate also needs matches that had lasted as long as the window. Their
-- number is baseline_window_n, and the rate is null if it is below the minimum.
CREATE OR REPLACE VIEW serving.session_view AS
SELECT s.simulation_id, s.shard, s.match_id, s.revision, 'simulation'::text AS label,
       s.source_type, s.tournament_id, s.map, s.mode, s.metric_version,
       s.status, s.reason, s.truncated, s.version, s.event_count,
       s.playback_speed, s.start_at, s.last_event_at, s.elapsed_s,
       s.phase, s.phase_s, s.window_s,
       s.alive, s.alive_teams, s.alive_reason,
       CASE WHEN s.roster_valid THEN s.hits END AS hits,
       CASE WHEN s.roster_valid THEN s.kills END AS kills,
       CASE WHEN s.roster_valid THEN s.damage END AS damage,
       CASE WHEN s.roster_valid THEN s.window_hits END AS window_hits,
       CASE WHEN s.roster_valid
            THEN s.window_hits * 60 / NULLIF(s.window_s, 0) END
           AS window_hits_per_minute,
       p.snapshot_id AS baseline_snapshot_id,
       p.metric_version AS baseline_metric_version,
       b.n AS baseline_n, s.baseline_min_matches, d.reason AS baseline_reason,
       CASE WHEN d.reason IS NULL THEN b.hits END AS baseline_hits,
       CASE WHEN d.reason IS NULL THEN b.kills END AS baseline_kills,
       CASE WHEN d.reason IS NULL THEN b.damage END AS baseline_damage,
       CASE WHEN d.reason IS NULL AND b.window_n >= s.baseline_min_matches
            THEN b.window_hits * 60 / NULLIF(s.window_s, 0) END
           AS baseline_window_hits_per_minute,
       CASE WHEN d.reason IS NULL THEN s.hits - b.hits END AS hits_delta,
       CASE WHEN d.reason IS NULL THEN s.kills - b.kills END AS kills_delta,
       CASE WHEN d.reason IS NULL THEN s.damage - b.damage END AS damage_delta,
       CASE WHEN d.reason IS NULL AND b.window_n >= s.baseline_min_matches
            THEN (s.window_hits - b.window_hits) * 60 / NULLIF(s.window_s, 0) END
           AS window_hits_per_minute_delta,
       s.last_ingestion_at, s.topic_lag, s.synced_at,
       b.window_n AS baseline_window_n
FROM simulation.sessions s
LEFT JOIN serving.snapshots p ON p.load_id = s.baseline_load_id
CROSS JOIN LATERAL (
    SELECT CASE
        WHEN NOT s.roster_valid THEN 'roster_invalid'
        WHEN s.start_key IS NULL OR s.elapsed_s IS NULL THEN 'start_unverified'
        WHEN 'unknown' IN (s.map, s.mode) THEN 'cohort_unknown'
        WHEN p.load_id IS NULL THEN 'no_cutoff'
        WHEN p.definition <> s.definition THEN 'definition_mismatch'
        WHEN s.phase_s IS NULL THEN 'phase_unknown' END AS reason) r
CROSS JOIN LATERAL (
    SELECT count(*) AS n, avg(x.hits) AS hits, avg(x.kills) AS kills,
           avg(x.damage) AS damage,
           count(*) FILTER (WHERE h.begin_s + s.phase_s >= s.window_s) AS window_n,
           avg(x.window_hits) FILTER (WHERE h.begin_s + s.phase_s >= s.window_s)
               AS window_hits
    FROM serving.coverage c
    JOIN serving.phases h ON h.load_id = c.load_id AND h.shard = c.shard
        AND h.match_id = c.match_id AND h.phase = s.phase
    CROSS JOIN LATERAL (
        SELECT count(*) FILTER (WHERE f.kind = 'hit') AS hits,
               count(*) FILTER (WHERE f.kind = 'kill') AS kills,
               coalesce(sum(f.damage), 0) AS damage,
               count(*) FILTER (WHERE f.kind = 'hit'
                   AND f.elapsed_s >= h.begin_s + s.phase_s - s.window_s)
                   AS window_hits
        FROM serving.combat_facts f
        WHERE f.load_id = c.load_id AND f.shard = c.shard
            AND f.match_id = c.match_id
            AND f.elapsed_s <= h.begin_s + s.phase_s
            AND (f.elapsed_s < h.end_s OR f.phase = h.phase
                 OR h.begin_s = h.end_s)) x
    WHERE r.reason IS NULL AND c.load_id = s.baseline_load_id
        AND (c.shard, c.match_id) <> (s.shard, s.match_id)
        AND c.map = s.map AND c.mode = s.mode AND c.roster_valid
        AND c.end_key < s.start_key
        AND h.end_s - h.begin_s >= s.phase_s) b
CROSS JOIN LATERAL (
    SELECT coalesce(r.reason, CASE WHEN b.n < s.baseline_min_matches
                                   THEN 'insufficient_sample' END) AS reason) d;

-- Equal kills and damage share a place. This is not a tournament score.
CREATE OR REPLACE VIEW serving.session_teams AS
SELECT t.*, rank() OVER (PARTITION BY simulation_id, shard, match_id
                         ORDER BY kills DESC, damage DESC) AS place
FROM (
    SELECT s.simulation_id, s.shard, s.match_id, m.team_id,
           count(e.event_index) FILTER (WHERE e.kind = 'kill') AS kills,
           count(e.event_index) FILTER (WHERE e.kind = 'hit') AS hits,
           coalesce(sum(e.damage), 0) AS damage
    FROM simulation.sessions s
    CROSS JOIN LATERAL unnest(s.teams) m (team_id)
    LEFT JOIN simulation.event_ledger e ON e.simulation_id = s.simulation_id
        AND e.shard = s.shard AND e.match_id = s.match_id AND e.team = m.team_id
    WHERE s.roster_valid
    GROUP BY s.simulation_id, s.shard, s.match_id, m.team_id) t;

-- killer_team is null if the kill is not credited to an opposing team.
CREATE OR REPLACE VIEW serving.session_feed AS
SELECT simulation_id, shard, match_id, position, event_index, event_time,
       elapsed_s, phase, team AS killer_team, victim_team
FROM simulation.event_ledger WHERE kind = 'kill';

CREATE OR REPLACE VIEW serving.session_windows AS
SELECT s.simulation_id, s.shard, s.match_id, c.window_index,
       c.window_index * 60 AS window_start_s, c.phase,
       coalesce(sum(c.n) FILTER (WHERE c.metric = 'events'), 0) AS events,
       CASE WHEN s.roster_valid THEN
           coalesce(sum(c.n) FILTER (WHERE c.metric = 'hits'), 0) END AS hits,
       CASE WHEN s.roster_valid THEN
           coalesce(sum(c.n) FILTER (WHERE c.metric = 'kills'), 0) END AS kills,
       CASE WHEN s.roster_valid THEN
           coalesce(sum(c.value) FILTER (WHERE c.metric = 'hits'), 0) END AS damage
FROM simulation.sessions s
JOIN simulation.contributions c USING (simulation_id, shard, match_id)
GROUP BY s.simulation_id, s.shard, s.match_id, s.roster_valid, c.window_index,
         c.phase;

-- Privileges

GRANT USAGE ON SCHEMA serving TO wwdm_canonical, wwdm_simulation, wwdm_reader;
GRANT USAGE ON SCHEMA simulation TO wwdm_simulation;
GRANT USAGE ON SCHEMA collection TO wwdm_canonical;
GRANT SELECT, INSERT ON collection.runs, collection.run_results TO wwdm_canonical;
GRANT SELECT, INSERT, UPDATE, DELETE ON
    serving.snapshots, serving.active_snapshot, serving.coverage,
    serving.contributions, serving.participants, serving.teams, serving.quality,
    serving.failed_matches, serving.phases, serving.combat_facts,
    serving.run_status, serving.recent_contributions, serving.event_ledger
    TO wwdm_canonical;
GRANT SELECT, INSERT, UPDATE, DELETE ON
    simulation.sessions, simulation.contributions, simulation.event_ledger
    TO wwdm_simulation;
GRANT SELECT ON serving.active_snapshot TO wwdm_simulation; -- to pin the baseline
GRANT SELECT ON
    serving.current_snapshot, serving.historical, serving.recent, serving.unified,
    serving.unified_totals, serving.pending, serving.overview,
    serving.overview_participants, serving.overview_quality,
    serving.overview_failures, serving.overview_runs,
    serving.history_combat, serving.history_weapons,
    serving.history_distribution, serving.tournament, serving.session_view,
    serving.session_teams, serving.session_feed, serving.session_windows
    TO wwdm_canonical, wwdm_reader;
