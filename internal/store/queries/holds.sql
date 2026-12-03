-- name: ClaimHoldCheckpoint :execrows
INSERT INTO hold_checkpoints (org_id, pipeline_id, generation, epoch)
VALUES (@org_id, @pipeline_id, @generation, @epoch)
ON CONFLICT (org_id, pipeline_id) DO UPDATE SET generation = EXCLUDED.generation, epoch = EXCLUDED.epoch
WHERE (hold_checkpoints.generation, hold_checkpoints.epoch) < (EXCLUDED.generation, EXCLUDED.epoch);

-- name: DeleteHolds :exec
DELETE FROM holds WHERE org_id = @org_id AND pipeline_id = @pipeline_id;

-- name: InsertHold :exec
INSERT INTO holds (org_id, pipeline_id, stream, column_name, whole, reason, since_generation, since_epoch, start_time, cells, discarded, releasing,
    cause, refused_release, refusal)
VALUES (@org_id, @pipeline_id, @stream, @column_name, @whole, @reason, @since_generation, @since_epoch, @start_time, @cells, @discarded, @releasing,
    @cause, @refused_release, @refusal)
ON CONFLICT DO NOTHING;

-- name: ListHolds :many
-- With the hold's release, if any: one that waits for the next run, one
-- being patched in, or the one the hold refused. By stream and column, the
-- column held whole first, after (after_stream, after_column, after_cells),
-- where after_cells is whether the last was a cell hold; only the holds of
-- one column if stream and column_name are set.
SELECT h.stream, h.column_name, h.whole, h.reason, h.since_generation, h.since_epoch, h.start_time, h.cells,
    h.discarded, h.releasing, h.cause, h.refused_release, h.refusal, r.id AS release_id, r.discard AS release_discards,
    r.ends AS release_ends
FROM holds h
LEFT JOIN hold_releases r ON r.org_id = h.org_id AND r.pipeline_id = h.pipeline_id AND r.stream = h.stream
    AND r.column_name = h.column_name AND r.whole = h.whole
    AND r.since_generation = h.since_generation AND r.since_epoch = h.since_epoch
WHERE h.org_id = @org_id AND h.pipeline_id = @pipeline_id
  AND (sqlc.narg('stream')::text IS NULL OR h.stream = sqlc.narg('stream') AND h.column_name = sqlc.narg('column_name')::text)
  AND (h.stream, h.column_name, NOT h.whole) > (@after_stream::text, @after_column::text, @after_cells::boolean)
ORDER BY h.stream, h.column_name, NOT h.whole
LIMIT @max_rows;

-- name: InsertHoldRelease :one
INSERT INTO hold_releases (org_id, id, pipeline_id, stream, column_name, whole, since_generation, since_epoch, discard, new_version, principal)
VALUES (@org_id, @id, @pipeline_id, @stream, @column_name, @whole, @since_generation, @since_epoch, @discard, @new_version, @principal)
ON CONFLICT (org_id, pipeline_id, stream, column_name, whole, since_generation, since_epoch)
    DO UPDATE SET id = hold_releases.id, ends = hold_releases.ends AND EXCLUDED.discard
RETURNING id, discard, new_version;

-- name: PendingHoldReleases :many
-- The releases of holds still open, not being patched in, and not refused,
-- for a run to take: of a hold not discarded, or a release that ends a
-- discarded one. A release a person discarded counts as a discard, and
-- while its column is being patched in, a run gets it too: in one in which
-- the stream doesn't hold, it ends the replay that took it.
SELECT r.id, r.stream, r.column_name, r.since_generation, r.since_epoch, r.discard, r.new_version, r.ends, r.ends_cells
FROM hold_releases r
WHERE r.org_id = @org_id AND r.pipeline_id = @pipeline_id AND (
    EXISTS (
        SELECT 1 FROM holds h
        WHERE h.org_id = r.org_id AND h.pipeline_id = r.pipeline_id AND h.stream = r.stream
            AND h.column_name = r.column_name AND h.whole = r.whole
            AND h.since_generation = r.since_generation AND h.since_epoch = r.since_epoch
            AND (NOT h.discarded OR NOT (r.discard OR r.ends)) AND NOT h.releasing AND r.id IS DISTINCT FROM h.refused_release)
    OR r.ends AND EXISTS (
        SELECT 1 FROM holds h
        WHERE h.org_id = r.org_id AND h.pipeline_id = r.pipeline_id AND h.stream = r.stream
            AND h.column_name = r.column_name AND h.releasing))
ORDER BY r.create_time, r.id;

-- name: EndHoldReleases :execrows
-- Marks a person's discard on the releases of the stream's column, but
-- those that end a discarded hold, with the held cells of the column they
-- saw. A run matches them to the releases its replay took by ID, so one of
-- an older hold, marked too, does nothing. The transaction has locked them
-- (LockHoldReleases).
UPDATE hold_releases r SET ends = true, ends_cells = @cells
WHERE r.org_id = @org_id AND r.pipeline_id = @pipeline_id AND r.stream = @stream AND r.column_name = @column_name
    AND NOT r.discard AND NOT EXISTS (
        SELECT 1 FROM holds h
        WHERE h.org_id = r.org_id AND h.pipeline_id = r.pipeline_id AND h.stream = r.stream
            AND h.column_name = r.column_name AND h.whole = r.whole
            AND h.since_generation = r.since_generation AND h.since_epoch = r.since_epoch AND h.discarded);

-- name: LockHoldReleases :exec
-- Locks the releases of the stream's column, by ID. A statement that locks
-- more than one of a pipeline's releases locks them in that order first,
-- so two transactions never wait on each other.
SELECT id FROM hold_releases
WHERE org_id = @org_id AND pipeline_id = @pipeline_id AND stream = @stream AND column_name = @column_name
ORDER BY id
FOR UPDATE;

-- name: LapseHoldReleases :exec
-- Unmarks the releases a person discarded that are over: no hold of theirs
-- is left, and their column isn't being patched in. One its hold refused
-- keeps the mark, which its refusal tells of. They're locked by ID first.
WITH lapsed AS MATERIALIZED (
    SELECT r.id FROM hold_releases r
    WHERE r.org_id = @org_id AND r.pipeline_id = @pipeline_id AND r.ends
        AND NOT EXISTS (
            SELECT 1 FROM holds h
            WHERE h.org_id = r.org_id AND h.pipeline_id = r.pipeline_id AND h.stream = r.stream
                AND h.column_name = r.column_name AND h.whole = r.whole
                AND h.since_generation = r.since_generation AND h.since_epoch = r.since_epoch)
        AND NOT EXISTS (
            SELECT 1 FROM holds h
            WHERE h.org_id = r.org_id AND h.pipeline_id = r.pipeline_id AND h.stream = r.stream
                AND h.column_name = r.column_name AND h.releasing)
    ORDER BY r.id
    FOR UPDATE OF r
)
UPDATE hold_releases SET ends = false
FROM lapsed WHERE hold_releases.org_id = @org_id AND hold_releases.id = lapsed.id;

-- name: DeleteHoldRelease :exec
DELETE FROM hold_releases WHERE org_id = @org_id AND id = @id;

-- name: NewestHoldRelease :one
-- What a supervisor compares to see a new release. With the count, because a
-- server with a slower clock gives a release an ID older than the newest.
SELECT coalesce(count(*)::text || '/' || max(id::text), '')::text FROM hold_releases WHERE org_id = @org_id AND pipeline_id = @pipeline_id;

-- name: NewestHoldReleaseAt :one
SELECT coalesce(count(*)::text || '/' || max(id::text), '')::text FROM hold_releases
WHERE org_id = @org_id AND pipeline_id = @pipeline_id AND create_time <= @at;
