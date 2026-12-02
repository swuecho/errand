-- errand: the tables background jobs live in.
--
-- Copy this file into your migrations, or run Errand.install when the program
-- starts. Every statement is safe to run again.

CREATE TABLE IF NOT EXISTS errand_jobs (
  id BIGSERIAL PRIMARY KEY,
  kind TEXT NOT NULL,
  queue TEXT NOT NULL DEFAULT 'default',
  args TEXT NOT NULL,
  state TEXT NOT NULL DEFAULT 'available'
    CHECK (state IN ('pending', 'available', 'running', 'completed', 'discarded', 'cancelled')),
  priority INTEGER NOT NULL DEFAULT 0,
  run_at TIMESTAMPTZ NOT NULL DEFAULT now(),
  attempt INTEGER NOT NULL DEFAULT 0,
  max_attempts INTEGER NOT NULL DEFAULT 20,
  locked_by TEXT,
  locked_until TIMESTAMPTZ,
  unique_key TEXT,
  -- The states in which unique_key keeps another job of that key out, or NULL
  -- when there is no key.
  unique_states TEXT[],
  last_error TEXT,
  -- Every failure, the first first: {"at": seconds since 1970, "attempt": n,
  -- "error": text}.
  errors JSONB NOT NULL DEFAULT '[]',
  tags TEXT[] NOT NULL DEFAULT '{}',
  metadata JSONB NOT NULL DEFAULT '{}',
  -- Set by Errand.Admin.cancel on a running job: its worker stops it, and it
  -- is cancelled rather than retried.
  cancel_requested_at TIMESTAMPTZ,
  created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
  finished_at TIMESTAMPTZ,
  -- A task of a workflow (Errand.Workflow): its workflow, its name in it, the
  -- names of the tasks it waits for, and which of their failures it goes
  -- ahead after anyway ('discarded', 'cancelled', 'deleted'). blocked_by is
  -- the task whose failure cancelled it, so that retrying that task brings it
  -- back. output is what it recorded for the tasks after it. condition is a
  -- CEL expression over what it waits for: when it is false, the task is
  -- skipped (cancelled) instead of run.
  workflow_id TEXT,
  task TEXT,
  deps TEXT[] NOT NULL DEFAULT '{}',
  ignore_deps TEXT[] NOT NULL DEFAULT '{}',
  blocked_by TEXT,
  output TEXT,
  condition TEXT
);

-- What a worker asks for: the jobs of a queue that are due, most urgent first.
CREATE INDEX IF NOT EXISTS errand_jobs_fetch
  ON errand_jobs (queue, priority DESC, run_at, id)
  WHERE state = 'available';

-- Jobs whose worker has stopped answering.
CREATE INDEX IF NOT EXISTS errand_jobs_leases
  ON errand_jobs (locked_until)
  WHERE state = 'running';

-- A worker's running jobs, for heartbeats and graceful release.
CREATE INDEX IF NOT EXISTS errand_jobs_locked_by
  ON errand_jobs (locked_by)
  WHERE state = 'running';

-- Finished jobs by completion time, for pruning old rows.
CREATE INDEX IF NOT EXISTS errand_jobs_finished
  ON errand_jobs (finished_at)
  WHERE state IN ('completed', 'cancelled', 'discarded');

-- Queue and state summaries, and filtered admin listings.
CREATE INDEX IF NOT EXISTS errand_jobs_queue_state
  ON errand_jobs (queue, state);

CREATE INDEX IF NOT EXISTS errand_jobs_state_id
  ON errand_jobs (state, id DESC);

-- The last time each recurring job was enqueued, so that several processes
-- enqueue it once.
CREATE TABLE IF NOT EXISTS errand_periodic (
  name TEXT PRIMARY KEY,
  last_tick TIMESTAMPTZ NOT NULL
);

-- ---------- workflows ----------

-- A workflow: its tasks are rows of errand_jobs with its id. attempt is how
-- many times it has been run, counting each Errand.Workflow.retry.
CREATE TABLE IF NOT EXISTS errand_workflows (
  id TEXT PRIMARY KEY,
  name TEXT,
  attempt INTEGER NOT NULL DEFAULT 1,
  created_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

-- A table made before workflows, or before any of these: their columns, and
-- the state 'pending'.
ALTER TABLE errand_jobs ADD COLUMN IF NOT EXISTS workflow_id TEXT;
ALTER TABLE errand_jobs ADD COLUMN IF NOT EXISTS task TEXT;
ALTER TABLE errand_jobs ADD COLUMN IF NOT EXISTS deps TEXT[] NOT NULL DEFAULT '{}';
ALTER TABLE errand_jobs ADD COLUMN IF NOT EXISTS ignore_deps TEXT[] NOT NULL DEFAULT '{}';
ALTER TABLE errand_jobs ADD COLUMN IF NOT EXISTS blocked_by TEXT;
ALTER TABLE errand_jobs ADD COLUMN IF NOT EXISTS output TEXT;
ALTER TABLE errand_jobs ADD COLUMN IF NOT EXISTS condition TEXT;
DO $$
BEGIN
  IF NOT EXISTS (
    SELECT 1 FROM pg_constraint
    WHERE conname = 'errand_jobs_state_check'
      AND conrelid = 'errand_jobs'::regclass
      AND pg_get_constraintdef(oid) LIKE '%pending%'
  ) THEN
    ALTER TABLE errand_jobs DROP CONSTRAINT IF EXISTS errand_jobs_state_check;
    ALTER TABLE errand_jobs ADD CONSTRAINT errand_jobs_state_check
      CHECK (state IN ('pending', 'available', 'running', 'completed', 'discarded', 'cancelled'));
  END IF;
END
$$;

-- Each task once in its workflow, and how a task's dependents are found.
CREATE UNIQUE INDEX IF NOT EXISTS errand_jobs_workflow
  ON errand_jobs (workflow_id, task)
  WHERE workflow_id IS NOT NULL;

INSERT INTO errand_workflows (id)
  SELECT DISTINCT workflow_id FROM errand_jobs WHERE workflow_id IS NOT NULL
  ON CONFLICT DO NOTHING;

-- The tasks of one workflow take turns in the functions below, by this lock.
-- Without it, the last two tasks another waits for, completing at once in two
-- transactions, would each see the other unfinished, and neither would make
-- it due. Each statement after the lock sees what was committed before it was
-- granted.
CREATE OR REPLACE FUNCTION errand_workflow_lock(wf TEXT) RETURNS void
LANGUAGE sql AS $$
  SELECT pg_advisory_xact_lock(hashtext('errand_workflow'), hashtext(wf))
$$;

-- The parameters of these functions are named p_..., so that none is taken
-- for a column of errand_jobs of the same name, as it would be.

-- The first of p_deps that failed, and how: discarded, cancelled, or deleted
-- (no longer in the table), and not a failure the task ignores.
CREATE OR REPLACE FUNCTION errand_failed_dep(p_wf TEXT, p_deps TEXT[], p_ign TEXT[],
  OUT task TEXT, OUT state TEXT)
LANGUAGE sql STABLE AS $$
  SELECT u.n, coalesce(d.state, 'deleted')
  FROM unnest(p_deps) WITH ORDINALITY AS u(n, i)
  LEFT JOIN errand_jobs d ON d.workflow_id = p_wf AND d.task = u.n
  WHERE coalesce(d.state, 'deleted') IN ('discarded', 'cancelled', 'deleted')
    AND NOT coalesce(d.state, 'deleted') = ANY (p_ign)
  ORDER BY u.i LIMIT 1
$$;

-- Whether one of p_deps is still to finish.
CREATE OR REPLACE FUNCTION errand_waiting_dep(p_wf TEXT, p_deps TEXT[]) RETURNS boolean
LANGUAGE sql STABLE AS $$
  SELECT EXISTS (
    SELECT 1 FROM errand_jobs d
    WHERE d.workflow_id = p_wf AND d.task = ANY (p_deps)
      AND d.state IN ('pending', 'available', 'running'))
$$;

-- The pending tasks of a workflow that wait for the task p_changed (or all of
-- them, if it is NULL): cancelled if one of their dependencies failed, due if
-- none is still to finish. A cancelled one cancels its own, by the trigger.
CREATE OR REPLACE FUNCTION errand_workflow_settle(p_wf TEXT, p_changed TEXT) RETURNS void
LANGUAGE plpgsql AS $$
BEGIN
  UPDATE errand_jobs j
  SET state = 'cancelled', finished_at = now(),
      blocked_by = f.task,
      last_error = format('%s was %s', f.task, f.state)
  FROM (
    SELECT j2.id, d.task, d.state
    FROM errand_jobs j2,
         LATERAL errand_failed_dep(j2.workflow_id, j2.deps, j2.ignore_deps) d
    WHERE j2.workflow_id = p_wf AND j2.state = 'pending'
      AND (p_changed IS NULL OR p_changed = ANY (j2.deps))
      AND d.task IS NOT NULL
  ) f
  WHERE j.id = f.id;
  UPDATE errand_jobs j SET state = 'available', run_at = greatest(j.run_at, now())
  WHERE j.workflow_id = p_wf AND j.state = 'pending'
    AND (p_changed IS NULL OR p_changed = ANY (j.deps))
    AND NOT errand_waiting_dep(j.workflow_id, j.deps);
END
$$;

-- When a task's state changes, or it is deleted, in the same transaction:
--   completed, discarded, cancelled or deleted: what waits for it is settled,
--   back from discarded or cancelled (retried): the tasks it cancelled wait
--     again.
-- However the change is made: by a worker, Errand.Admin or SQL of your own.
CREATE OR REPLACE FUNCTION errand_workflow_step() RETURNS trigger
LANGUAGE plpgsql AS $$
BEGIN
  IF TG_OP = 'DELETE' THEN
    PERFORM errand_workflow_lock(OLD.workflow_id);
    PERFORM errand_workflow_settle(OLD.workflow_id, OLD.task);
    RETURN NULL;
  END IF;
  PERFORM errand_workflow_lock(NEW.workflow_id);
  IF NEW.state IN ('completed', 'discarded', 'cancelled') THEN
    PERFORM errand_workflow_settle(NEW.workflow_id, NEW.task);
  END IF;
  IF OLD.state IN ('discarded', 'cancelled')
     AND NEW.state NOT IN ('discarded', 'cancelled') THEN
    UPDATE errand_jobs j
    SET state = 'pending', finished_at = NULL, blocked_by = NULL, last_error = NULL
    WHERE j.workflow_id = NEW.workflow_id AND j.state = 'cancelled'
      AND j.blocked_by = NEW.task;
  END IF;
  RETURN NULL;
END
$$;

DO $$
BEGIN
  IF NOT EXISTS (
    SELECT 1 FROM pg_trigger
    WHERE tgname = 'errand_workflow'
      AND tgrelid = 'errand_jobs'::regclass
      AND NOT tgisinternal
  ) THEN
    CREATE TRIGGER errand_workflow
      AFTER UPDATE OF state ON errand_jobs
      FOR EACH ROW
      WHEN (NEW.workflow_id IS NOT NULL AND OLD.state IS DISTINCT FROM NEW.state)
      EXECUTE FUNCTION errand_workflow_step();
  END IF;
  IF NOT EXISTS (
    SELECT 1 FROM pg_trigger
    WHERE tgname = 'errand_workflow_delete'
      AND tgrelid = 'errand_jobs'::regclass
      AND NOT tgisinternal
  ) THEN
    CREATE TRIGGER errand_workflow_delete
      AFTER DELETE ON errand_jobs
      FOR EACH ROW
      WHEN (OLD.workflow_id IS NOT NULL)
      EXECUTE FUNCTION errand_workflow_step();
  END IF;
END
$$;

-- Adds tasks to a workflow: a new one (p_is_new), or one in the table already.
-- Each task's p_deps and p_ign are its names joined by chr(31). A task is due at
-- once if what it waits for is done, and cancelled at once if some of it
-- failed. p_conds holds each task's condition, or '' for none. Returns the new
-- jobs' ids.
DROP FUNCTION IF EXISTS errand_workflow_add(TEXT, TEXT, BOOLEAN, TEXT[], TEXT[],
  TEXT[], TEXT[], INT[], INT[], TEXT[], TEXT[]);
CREATE OR REPLACE FUNCTION errand_workflow_add(
  p_wf TEXT, p_wf_name TEXT, p_is_new BOOLEAN,
  p_tasks TEXT[], p_kinds TEXT[], p_queues TEXT[], p_args TEXT[],
  p_priorities INT[], p_attempts INT[], p_deps TEXT[], p_ign TEXT[],
  p_conds TEXT[])
RETURNS SETOF BIGINT
LANGUAGE plpgsql AS $$
DECLARE
  ids BIGINT[];
BEGIN
  PERFORM errand_workflow_lock(p_wf);
  IF p_is_new THEN
    INSERT INTO errand_workflows (id, name) VALUES (p_wf, p_wf_name);
  ELSIF NOT EXISTS (SELECT 1 FROM errand_workflows WHERE id = p_wf) THEN
    RAISE EXCEPTION 'errand: there is no workflow %', p_wf;
  END IF;
  WITH added AS (
    INSERT INTO errand_jobs (workflow_id, task, kind, queue, args, priority,
                             max_attempts, deps, ignore_deps, condition, state)
    SELECT p_wf, x.t, x.k, x.q, x.a, x.p, x.m, x.d, x.i, nullif(x.c, ''),
      CASE WHEN cardinality(x.d) = 0 THEN 'available'
           WHEN x.d && p_tasks THEN 'pending'
           WHEN errand_waiting_dep(p_wf, x.d) THEN 'pending'
           WHEN (errand_failed_dep(p_wf, x.d, x.i)).task IS NOT NULL THEN 'pending'
           ELSE 'available' END
    FROM (SELECT t, k, q, a, p, m, c,
                 coalesce(string_to_array(nullif(d, ''), chr(31)), '{}') AS d,
                 coalesce(string_to_array(nullif(i, ''), chr(31)), '{}') AS i
          FROM unnest(p_tasks, p_kinds, p_queues, p_args, p_priorities, p_attempts,
                      p_deps, p_ign, p_conds)
            AS u(t, k, q, a, p, m, d, i, c)) x
    RETURNING id)
  SELECT array_agg(id) INTO ids FROM added;
  -- What waits for a task that failed is cancelled, as if it had just failed.
  UPDATE errand_jobs j
  SET state = 'cancelled', finished_at = now(),
      blocked_by = f.task,
      last_error = format('%s was %s', f.task, f.state)
  FROM (
    SELECT j2.id, d.task, d.state
    FROM errand_jobs j2,
         LATERAL errand_failed_dep(p_wf, j2.deps, j2.ignore_deps) d
    WHERE j2.id = ANY (ids) AND j2.state = 'pending'
      AND d.task IS NOT NULL
  ) f
  WHERE j.id = f.id;
  RETURN QUERY SELECT unnest(ids);
END
$$;

-- Runs a workflow again, once none of its tasks is pending, available or
-- running. p_mode: 'all' its tasks, 'failed' the discarded and cancelled ones,
-- 'failed_and_downstream' those and every task after them. Returns how many
-- tasks, -1 if a task is still to finish, -2 if there is no such workflow.
CREATE OR REPLACE FUNCTION errand_workflow_retry(p_wf TEXT, p_mode TEXT, p_reset_history BOOLEAN)
RETURNS INTEGER
LANGUAGE plpgsql AS $$
DECLARE
  n INTEGER;
BEGIN
  PERFORM errand_workflow_lock(p_wf);
  IF NOT EXISTS (SELECT 1 FROM errand_workflows WHERE id = p_wf) THEN
    RETURN -2;
  END IF;
  IF EXISTS (SELECT 1 FROM errand_jobs WHERE workflow_id = p_wf
             AND state IN ('pending', 'available', 'running')) THEN
    RETURN -1;
  END IF;
  WITH RECURSIVE picked(task) AS (
      SELECT j.task FROM errand_jobs j
      WHERE j.workflow_id = p_wf
        AND (p_mode = 'all' OR j.state IN ('discarded', 'cancelled'))
    UNION
      SELECT j.task FROM errand_jobs j JOIN picked p ON p.task = ANY (j.deps)
      WHERE j.workflow_id = p_wf AND p_mode = 'failed_and_downstream')
  UPDATE errand_jobs j
  SET state = 'pending', attempt = 0, run_at = now(), finished_at = NULL,
      blocked_by = NULL, output = NULL,
      last_error = CASE WHEN p_reset_history THEN NULL ELSE j.last_error END,
      errors = CASE WHEN p_reset_history THEN '[]' ELSE j.errors END,
      cancel_requested_at = NULL
  WHERE j.workflow_id = p_wf AND j.task IN (SELECT task FROM picked);
  GET DIAGNOSTICS n = ROW_COUNT;
  IF n > 0 THEN
    UPDATE errand_workflows SET attempt = attempt + 1 WHERE id = p_wf;
    PERFORM errand_workflow_settle(p_wf, NULL);
  END IF;
  RETURN n;
END
$$;

-- ---------- waking workers ----------

-- A job that can be run now, inserted or made so by an update (a retry, a
-- workflow task whose dependencies are done, a job put back by a worker that
-- stopped), is announced on the channel errand_jobs, with its queue as the
-- payload. A worker that listens (Errand.Worker.create ~listen) takes it at
-- once instead of at its next poll. It is only a hint: workers poll anyway,
-- for jobs that become due with time and for a notification that is missed.
-- PostgreSQL sends one notification per queue per transaction, at commit, and
-- none for a transaction that rolls back.
CREATE OR REPLACE FUNCTION errand_notify_inserted() RETURNS trigger
LANGUAGE plpgsql AS $$
BEGIN
  PERFORM pg_notify('errand_jobs', q.queue)
  FROM (SELECT DISTINCT n.queue FROM errand_new n
        WHERE n.state = 'available' AND n.run_at <= now()) q;
  RETURN NULL;
END
$$;

CREATE OR REPLACE FUNCTION errand_notify_available() RETURNS trigger
LANGUAGE plpgsql AS $$
BEGIN
  PERFORM pg_notify('errand_jobs', NEW.queue);
  RETURN NULL;
END
$$;

-- Once per INSERT statement, so that enqueue_many is one notification.
DO $$
BEGIN
  IF NOT EXISTS (
    SELECT 1 FROM pg_trigger
    WHERE tgname = 'errand_notify_insert'
      AND tgrelid = 'errand_jobs'::regclass
      AND NOT tgisinternal
  ) THEN
    CREATE TRIGGER errand_notify_insert
      AFTER INSERT ON errand_jobs
      REFERENCING NEW TABLE AS errand_new
      FOR EACH STATEMENT
      EXECUTE FUNCTION errand_notify_inserted();
  END IF;
  IF NOT EXISTS (
    SELECT 1 FROM pg_trigger
    WHERE tgname = 'errand_notify_update'
      AND tgrelid = 'errand_jobs'::regclass
      AND NOT tgisinternal
  ) THEN
    CREATE TRIGGER errand_notify_update
      AFTER UPDATE OF state ON errand_jobs
      FOR EACH ROW
      WHEN (NEW.state = 'available' AND OLD.state <> 'available'
            AND NEW.run_at <= now())
      EXECUTE FUNCTION errand_notify_available();
  END IF;
END
$$;

-- ---------- tags, metadata, unique states, cancelling, errors ----------

-- A table made before these: their columns.
ALTER TABLE errand_jobs ADD COLUMN IF NOT EXISTS unique_states TEXT[];
ALTER TABLE errand_jobs ADD COLUMN IF NOT EXISTS tags TEXT[] NOT NULL DEFAULT '{}';
ALTER TABLE errand_jobs ADD COLUMN IF NOT EXISTS metadata JSONB NOT NULL DEFAULT '{}';
ALTER TABLE errand_jobs ADD COLUMN IF NOT EXISTS cancel_requested_at TIMESTAMPTZ;

-- errors was an array of text, with no time: each becomes {"at": null, ...}.
CREATE OR REPLACE FUNCTION errand_errors_of_text(p_errors TEXT[]) RETURNS JSONB
LANGUAGE sql IMMUTABLE AS $$
  SELECT coalesce(jsonb_agg(jsonb_build_object('at', NULL, 'attempt', n, 'error', e)
                            ORDER BY n), '[]'::jsonb)
  FROM unnest(p_errors) WITH ORDINALITY AS u(e, n)
$$;

DO $$
BEGIN
  IF (SELECT data_type FROM information_schema.columns
      WHERE table_schema = current_schema() AND table_name = 'errand_jobs'
        AND column_name = 'errors') = 'ARRAY' THEN
    ALTER TABLE errand_jobs ALTER COLUMN errors DROP DEFAULT;
    ALTER TABLE errand_jobs ALTER COLUMN errors TYPE JSONB
      USING errand_errors_of_text(errors);
    ALTER TABLE errand_jobs ALTER COLUMN errors SET DEFAULT '[]';
  END IF;
END
$$;

-- One failure, to append to errors.
CREATE OR REPLACE FUNCTION errand_error(p_attempt INTEGER, p_error TEXT) RETURNS JSONB
LANGUAGE sql STABLE AS $$
  SELECT jsonb_build_array(jsonb_build_object(
    'at', extract(epoch FROM now()), 'attempt', p_attempt, 'error', p_error))
$$;

-- One job for each unique key among the jobs in its unique_states. Those
-- always hold pending, available and running, so a job never moves into
-- them, by a worker, onto a key that is taken. Only a retry of a finished job
-- can, and that fails. Before unique_states, a key held while waiting or
-- running.
DO $$
BEGIN
  IF NOT EXISTS (
    SELECT 1 FROM pg_class c
    JOIN pg_namespace n ON n.oid = c.relnamespace
    WHERE n.nspname = current_schema() AND c.relname = 'errand_jobs_unique_key'
  ) THEN
    DROP INDEX IF EXISTS errand_jobs_unique;
    UPDATE errand_jobs SET unique_states = '{pending,available,running}'
      WHERE unique_key IS NOT NULL AND unique_states IS NULL;
  END IF;
END
$$;
CREATE UNIQUE INDEX IF NOT EXISTS errand_jobs_unique_key
  ON errand_jobs (unique_key)
  WHERE unique_key IS NOT NULL AND state = ANY (unique_states);

-- Jobs by tag, for Errand.Admin.list ~tag.
CREATE INDEX IF NOT EXISTS errand_jobs_tags ON errand_jobs USING gin (tags);

-- ---------- queues ----------

-- A queue that is paused (Errand.Admin.pause) is taken from by no worker
-- until it is resumed. A queue with no row here is not paused.
CREATE TABLE IF NOT EXISTS errand_queues (
  name TEXT PRIMARY KEY,
  paused_at TIMESTAMPTZ,
  updated_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

-- ---------- the leader ----------

-- Of the workers on these tables, the one that frees the jobs of workers
-- that are gone and deletes old rows: whoever holds this row and keeps
-- extending it. When it stops doing so, another takes it over.
CREATE TABLE IF NOT EXISTS errand_leader (
  name TEXT PRIMARY KEY,
  leader TEXT NOT NULL,
  elected_at TIMESTAMPTZ NOT NULL DEFAULT now(),
  expires_at TIMESTAMPTZ NOT NULL
);
