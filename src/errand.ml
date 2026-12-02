(* Errand: background jobs on PostgreSQL. See errand.mli. *)

open Lwt.Infix

let ( let* ) = Lwt_result.bind
let src = Logs.Src.create "errand" ~doc:"Background jobs"

module Log = (val Logs.src_log src : Logs.LOG)

(* ---------- kinds of job ---------- *)

type error = [ `Retry of string | `Discard of string | `Snooze of float ]

type ctx = {
  id : int;
  kind : string;
  attempt : int;
  max_attempts : int;
  queue : string;
  tags : string list;
  metadata : (string * Yojson.Safe.t) list;
}

type unique = {
  by_args : bool;
  by_queue : bool;
  period : float option;
  also : string list;  (** states, beyond the ones a key always holds in *)
}

let unique ?(by_args = false) ?(by_queue = false) ?period ?(also = []) () =
  (match period with
  | Some p when not (p > 0.) -> invalid_arg "Errand.unique: period is not > 0"
  | _ -> ());
  let also =
    List.sort_uniq compare
      (List.map
         (function
           | `Completed -> "completed"
           | `Discarded -> "discarded"
           | `Cancelled -> "cancelled")
         also)
  in
  { by_args; by_queue; period; also }

(* The states a unique key always holds in: a job moves between them, and
   out of them only to a finished state, so a worker never moves a job onto a
   key that is taken. *)
let unique_states_base = [ "pending"; "available"; "running" ]

type db = {
  use :
    'a.
    (Caqti_lwt.connection -> ('a, Caqti_error.t) result Lwt.t) ->
    ('a, Caqti_error.t) result Lwt.t;
}

type 'a kind = {
  name : string;
  queue : string;
  max_attempts : int;
  timeout : float option;
  backoff : int -> float;
  tags : string list;
  unique : unique option;
  encode : 'a -> string;
  decode : string -> ('a, string) result;
}

(* What runs a job: on its own, or in a transaction that also marks the job
   done. *)
type 'a run =
  | Plain of (ctx -> 'a -> (unit, error) result Lwt.t)
  | In_transaction of
      (ctx -> Caqti_lwt.connection -> 'a -> (unit, error) result Lwt.t)

type handler = Handler : 'a kind * 'a run -> handler

let rng = lazy (Random.State.make_self_init ())

(* attempt^4 seconds, plus up to 30 seconds per attempt at random so that
   jobs which failed together don't all come back together. *)
let default_backoff attempt =
  let n = float_of_int attempt in
  (n ** 4.) +. 15. +. Random.State.float (Lazy.force rng) (30. *. n)

let kind ?(queue = "default") ?(max_attempts = 20) ?timeout
    ?(backoff = default_backoff) ?(tags = []) ?unique ~encode ~decode name =
  if max_attempts < 1 then invalid_arg "Errand.kind: max_attempts is under 1";
  { name; queue; max_attempts; timeout; backoff; tags; unique; encode; decode }

let handle k run = Handler (k, Plain run)
let handle_in_transaction k run = Handler (k, In_transaction run)

(* ---------- the statements ---------- *)

module type CONN = Caqti_lwt.CONNECTION

module Q = struct
  open Caqti_request.Infix
  open Caqti_type

  (* A statement sent as it is. *)
  let literal sql =
    Caqti_request.create ~oneshot:true unit unit Caqti_mult.zero (fun _ ->
        Caqti_query.L sql)

  (* When a job is due: at a given time, or so many seconds from now. *)
  let due at delay =
    Printf.sprintf
      "COALESCE(to_timestamp(%s::float8), now() + make_interval(secs => %s))" at
      delay

  (* What a unique key's ON CONFLICT names: the index errand_jobs_unique_key. *)
  let on_unique =
    " ON CONFLICT (unique_key) WHERE unique_key IS NOT NULL AND state = ANY \
     (unique_states) DO NOTHING"

  let enqueue =
    (t3 (t3 string string string)
       (t2 (t2 int int) (t2 (option float) float))
       (t4 (option string) (option string) string string)
    ->? int)
      ("INSERT INTO errand_jobs (kind, queue, args, priority, max_attempts, \
        run_at, unique_key, unique_states, tags, metadata) VALUES ($1, $2, $3, \
        $4, $5, " ^ due "$6" "$7" ^ ", $8, $9::text[], $10::text[], $11::jsonb)"
     ^ on_unique ^ " RETURNING id")

  (* Many jobs of one kind: their arguments, and their unique keys ('' for
     none), as arrays. *)
  let enqueue_many =
    (t3 (t2 string string)
       (t2 (t2 int int) (t2 (option float) float))
       (t5 string string (option string) string string)
    ->* int)
      ("INSERT INTO errand_jobs (kind, queue, args, priority, max_attempts, \
        run_at, unique_key, unique_states, tags, metadata) SELECT $1::text, \
        $2::text, a, $3::int, $4::int, " ^ due "$5" "$6"
     ^ ", nullif(k, ''), CASE WHEN k = '' THEN NULL ELSE $9::text[] END, \
        $10::text[], $11::jsonb FROM unnest($7::text[], $8::text[]) AS u(a, k)"
     ^ on_unique ^ " RETURNING id")

  let now = (unit ->! float) "SELECT extract(epoch FROM now())::float8"

  (* Takes up to so many due jobs of a queue. SKIP LOCKED: a job another
     worker is taking this instant is passed over, not waited for. *)
  let claim =
    (t2 (t2 string float) (t2 string int)
    ->* t2
          (t3 int string (option string))
          (t4 string int int (t2 string string)))
      "UPDATE errand_jobs SET state = 'running', attempt = attempt + 1, \
       locked_by = $1, locked_until = now() + make_interval(secs => $2) WHERE \
       id IN (SELECT id FROM errand_jobs WHERE state = 'available' AND queue = \
       $3 AND run_at <= now() AND NOT EXISTS (SELECT 1 FROM errand_queues p \
       WHERE p.name = $3 AND p.paused_at IS NOT NULL) ORDER BY priority DESC, \
       run_at, id LIMIT $4 FOR UPDATE SKIP LOCKED) RETURNING id, kind, \
       condition, args, attempt, max_attempts, array_to_string(tags, chr(31)), \
       metadata::text"

  (* Each outcome is recorded only by the worker that still holds the job: one
     that lost it (its lease ran out and the job was taken again) writes
     nothing. *)
  (* With the output a workflow's task recorded, if any. *)
  let complete =
    (t3 int string (option string) ->* int)
      "UPDATE errand_jobs SET state = 'completed', finished_at = now(), \
       locked_by = NULL, locked_until = NULL, output = $3 WHERE id = $1 AND \
       locked_by = $2 RETURNING id"

  (* A job whose cancelling was asked for is cancelled rather than run
     again. Each says the state it left the job in. *)
  let retry =
    (t2 (t2 float string) (t2 int string) ->? string)
      "UPDATE errand_jobs SET state = CASE WHEN cancel_requested_at IS NOT \
       NULL THEN 'cancelled' WHEN attempt >= max_attempts THEN 'discarded' \
       ELSE 'available' END, finished_at = CASE WHEN cancel_requested_at IS \
       NOT NULL OR attempt >= max_attempts THEN now() END, run_at = now() + \
       make_interval(secs => $1), last_error = $2, errors = errors || \
       errand_error(attempt, $2), locked_by = NULL, locked_until = NULL WHERE \
       id = $3 AND locked_by = $4 RETURNING state"

  let discard =
    (t3 string int string ->? string)
      "UPDATE errand_jobs SET state = 'discarded', finished_at = now(), \
       last_error = $1, errors = errors || errand_error(attempt, $1), \
       locked_by = NULL, locked_until = NULL WHERE id = $2 AND locked_by = $3 \
       RETURNING state"

  (* A workflow's task whose condition is false: cancelled, and the reason
     given. *)
  let skip =
    (t3 string int string ->? string)
      "UPDATE errand_jobs SET state = 'cancelled', finished_at = now(), \
       last_error = $1, locked_by = NULL, locked_until = NULL WHERE id = $2 \
       AND locked_by = $3 RETURNING state"

  let snooze =
    (t3 float int string ->? string)
      "UPDATE errand_jobs SET state = CASE WHEN cancel_requested_at IS NOT \
       NULL THEN 'cancelled' ELSE 'available' END, finished_at = CASE WHEN \
       cancel_requested_at IS NOT NULL THEN now() END, attempt = attempt - 1, \
       run_at = now() + make_interval(secs => $1), locked_by = NULL, \
       locked_until = NULL WHERE id = $2 AND locked_by = $3 RETURNING state"

  (* Extends this worker's leases, and says which jobs it still holds, and
     which of them it is asked to cancel. *)
  let heartbeat =
    (t2 float string ->* t2 int bool)
      "UPDATE errand_jobs SET locked_until = now() + make_interval(secs => ?) \
       WHERE locked_by = ? AND state = 'running' RETURNING id, \
       cancel_requested_at IS NOT NULL"

  (* Jobs whose worker stopped extending their lease: it died, or lost the
     database for longer than a lease. *)
  let rescue =
    (unit ->* int)
      "UPDATE errand_jobs SET state = CASE WHEN cancel_requested_at IS NOT \
       NULL THEN 'cancelled' WHEN attempt >= max_attempts THEN 'discarded' \
       ELSE 'available' END, finished_at = CASE WHEN cancel_requested_at IS \
       NOT NULL OR attempt >= max_attempts THEN now() END, last_error = 'its \
       worker stopped answering', errors = errors || errand_error(attempt, \
       'its worker stopped answering'), locked_by = NULL, locked_until = NULL \
       WHERE state = 'running' AND locked_until < now() RETURNING id"

  (* What a worker still holds when it stops: put back, the attempt not
     counted; or cancelled, if that was asked for. *)
  let release =
    (string ->* int)
      "UPDATE errand_jobs SET state = CASE WHEN cancel_requested_at IS NOT \
       NULL THEN 'cancelled' ELSE 'available' END, finished_at = CASE WHEN \
       cancel_requested_at IS NOT NULL THEN now() END, attempt = attempt - 1, \
       locked_by = NULL, locked_until = NULL WHERE locked_by = ? AND state = \
       'running' RETURNING id"

  (* Whether a finished job, as [j], is past its state's retention: $1
     completed, $2 cancelled, $3 discarded (none: kept). *)
  let past_retention =
    "CASE j.state WHEN 'completed' THEN j.finished_at < now() - \
     make_interval(secs => $1) WHEN 'cancelled' THEN j.finished_at < now() - \
     make_interval(secs => $2) WHEN 'discarded' THEN $3::float8 IS NOT NULL \
     AND j.finished_at < now() - make_interval(secs => $3::float8) ELSE false \
     END"

  (* A workflow's tasks are deleted with it, below, and not before: one
     deleted early would count as failed for the tasks that wait for it. A
     batch at a time, so as not to hold many rows at once. *)
  let prune =
    (t3 float float (option float) ->* int)
      ("DELETE FROM errand_jobs WHERE id IN (SELECT j.id FROM errand_jobs j \
        WHERE j.workflow_id IS NULL AND j.state IN ('completed', 'cancelled', \
        'discarded') AND " ^ past_retention ^ " LIMIT 5000) RETURNING id")

  (* Workflows whose every task is past its state's retention, a batch at a
     time. *)
  let prune_workflows =
    (t3 float float (option float) ->* string)
      ("WITH done AS (SELECT j.workflow_id AS id FROM errand_jobs j WHERE \
        j.workflow_id IS NOT NULL GROUP BY j.workflow_id HAVING bool_and("
     ^ past_retention
     ^ ") LIMIT 500), tasks AS (DELETE FROM errand_jobs WHERE workflow_id IN \
        (SELECT id FROM done)) DELETE FROM errand_workflows WHERE id IN \
        (SELECT id FROM done) RETURNING id")

  (* Takes or keeps the leadership: a row comes back to the worker that
     holds it now. *)
  let elect =
    (t2 string float ->? string)
      "INSERT INTO errand_leader (name, leader, expires_at) VALUES ('default', \
       $1, now() + make_interval(secs => $2)) ON CONFLICT (name) DO UPDATE SET \
       leader = EXCLUDED.leader, expires_at = EXCLUDED.expires_at, elected_at \
       = CASE WHEN errand_leader.leader = EXCLUDED.leader THEN \
       errand_leader.elected_at ELSE now() END WHERE errand_leader.leader = \
       EXCLUDED.leader OR errand_leader.expires_at < now() RETURNING leader"

  let resign =
    (string ->. unit)
      "DELETE FROM errand_leader WHERE name = 'default' AND leader = ?"

  (* Claims a schedule's tick: a row comes back to the one caller that moved
     last_tick forward to it. *)
  let tick =
    (t2 string float ->? string)
      "INSERT INTO errand_periodic (name, last_tick) VALUES ($1, \
       to_timestamp($2)) ON CONFLICT (name) DO UPDATE SET last_tick = \
       EXCLUDED.last_tick WHERE errand_periodic.last_tick < EXCLUDED.last_tick \
       RETURNING name"

  let counts =
    (unit ->* t3 string string int)
      "SELECT queue, state, count(*)::int FROM errand_jobs GROUP BY queue, \
       state ORDER BY queue, state"

  let list =
    (t2 (t4 (option string) (option string) (option string) (option string)) int
    ->* t2 (t3 int string string)
          (t3 (t3 string int int) (option string) string))
      "SELECT id, kind, queue, state, attempt, max_attempts, last_error, \
       array_to_string(tags, chr(31)) FROM errand_jobs WHERE ($1::text IS NULL \
       OR state = $1) AND ($2::text IS NULL OR queue = $2) AND ($3::text IS \
       NULL OR kind = $3) AND ($4::text IS NULL OR tags @> ARRAY[$4::text]) \
       ORDER BY id DESC LIMIT $5"

  let cancel =
    (int ->* int)
      "UPDATE errand_jobs SET state = 'cancelled', finished_at = now() WHERE \
       id = ? AND state IN ('available', 'pending') RETURNING id"

  (* A running job: its worker is told, by a notification and at its next
     heartbeat, to stop it. *)
  let cancel_running =
    (int ->* int)
      "WITH c AS (UPDATE errand_jobs SET cancel_requested_at = \
       coalesce(cancel_requested_at, now()) WHERE id = $1 AND state = \
       'running' RETURNING id) SELECT c.id FROM c, LATERAL (SELECT \
       pg_notify('errand_cancel', c.id::text)) n"

  let pause =
    (string ->. unit)
      "INSERT INTO errand_queues (name, paused_at) VALUES ($1, now()) ON \
       CONFLICT (name) DO UPDATE SET paused_at = \
       coalesce(errand_queues.paused_at, now()), updated_at = now()"

  (* Listening workers look at it at once. *)
  let resume =
    (string ->! int)
      "WITH r AS (UPDATE errand_queues SET paused_at = NULL, updated_at = \
       now() WHERE name = $1) SELECT 1 FROM (SELECT pg_notify('errand_jobs', \
       $1)) n"

  let queues =
    (unit ->* t2 string (option float))
      "SELECT q.name, extract(epoch FROM p.paused_at)::float8 FROM (SELECT \
       DISTINCT queue AS name FROM errand_jobs UNION SELECT name FROM \
       errand_queues) q LEFT JOIN errand_queues p ON p.name = q.name ORDER BY \
       q.name"

  (* A workflow's task whose dependencies aren't all done waits again. *)
  let retry_now =
    (int ->* int)
      "UPDATE errand_jobs j SET state = CASE WHEN j.workflow_id IS NOT NULL \
       AND (errand_waiting_dep(j.workflow_id, j.deps) OR \
       (errand_failed_dep(j.workflow_id, j.deps, j.ignore_deps)).task IS NOT \
       NULL) THEN 'pending' ELSE 'available' END, run_at = now(), attempt = 0, \
       finished_at = NULL, blocked_by = NULL, cancel_requested_at = NULL WHERE \
       id = ? AND state IN ('discarded', 'cancelled') RETURNING id"
end

(* ---------- the tables ---------- *)

let schema = Schema_sql.sql

(* The file's statements: split at each semicolon, except within a $$-quoted
   function body. *)
let statements =
  let chunks = ref [] and cur = Buffer.create 256 and quoted = ref false in
  let n = String.length schema in
  let i = ref 0 in
  while !i < n do
    let c = schema.[!i] in
    if c = '$' && !i + 1 < n && schema.[!i + 1] = '$' then (
      quoted := not !quoted;
      Buffer.add_string cur "$$";
      i := !i + 2)
    else (
      if c = ';' && not !quoted then (
        chunks := Buffer.contents cur :: !chunks;
        Buffer.clear cur)
      else Buffer.add_char cur c;
      incr i)
  done;
  chunks := Buffer.contents cur :: !chunks;
  List.rev !chunks
  |> List.filter (fun chunk ->
      String.split_on_char '\n' chunk
      |> List.exists (fun line ->
          let line = String.trim line in
          line <> ""
          && not (String.length line >= 2 && String.sub line 0 2 = "--")))

let install (module C : CONN) =
  List.fold_left
    (fun acc sql ->
      let* () = acc in
      C.exec (Q.literal sql) ())
    (Lwt.return_ok ()) statements

(* ---------- enqueuing ---------- *)

(* [~at] is a time; [~delay] is from now. *)
let due fn at delay =
  match (at, delay) with
  | Some _, Some _ -> invalid_arg (fn ^ ": both ~at and ~delay")
  | at, delay -> (at, Float.max 0. (Option.value delay ~default:0.))

(* A PostgreSQL array of text, as text: {"a","b \"quoted\""}. *)
let text_array items =
  let quote s =
    let b = Buffer.create (String.length s + 2) in
    Buffer.add_char b '"';
    String.iter
      (fun c ->
        if c = '"' || c = '\\' then Buffer.add_char b '\\';
        Buffer.add_char b c)
      s;
    Buffer.add_char b '"';
    Buffer.contents b
  in
  "{" ^ String.concat "," (List.map quote items) ^ "}"

let metadata_text = function
  | [] -> "{}"
  | fields -> Yojson.Safe.to_string (`Assoc fields)

(* The unique key a job is stored with, and the states it holds in.

   - [unique_key] alone: that key, as it is, held while the job waits or
     runs, whatever its kind.
   - [unique]: a digest of the kind's name and what [unique] names (the
     argument as stored, the queue, the period the job is due in) and
     [unique_key], if given. *)
let unique_of ~(kind : _ kind) ~queue ~args ~run_at unique unique_key =
  match (unique, unique_key) with
  | None, None -> None
  | None, Some key -> Some (key, unique_states_base)
  | Some u, key ->
      let parts =
        List.concat
          [
            [ "kind=" ^ kind.name ];
            (if u.by_args then [ "args=" ^ args ] else []);
            (if u.by_queue then [ "queue=" ^ queue ] else []);
            (match u.period with
            | Some p ->
                [ Printf.sprintf "period=%.0f" (Float.floor (run_at /. p)) ]
            | None -> []);
            (match key with Some k -> [ "key=" ^ k ] | None -> []);
          ]
      in
      Some
        ( kind.name ^ ":"
          ^ Digest.to_hex (Digest.string (String.concat "\031" parts)),
          unique_states_base @ u.also )

(* When a job is due, by this process's clock: for a unique period. *)
let run_time at delay =
  match at with Some t -> t | None -> Unix.gettimeofday () +. delay

let enqueue ?at ?delay ?(priority = 0) ?queue ?max_attempts ?tags
    ?(metadata = []) ?unique ?unique_key (module C : CONN) kind arg =
  let at, delay = due "Errand.enqueue" at delay in
  let queue = Option.value queue ~default:kind.queue in
  let max_attempts = Option.value max_attempts ~default:kind.max_attempts in
  if max_attempts < 1 then invalid_arg "Errand.enqueue: max_attempts is under 1";
  let args = kind.encode arg in
  let unique = match unique with Some u -> Some u | None -> kind.unique in
  let key =
    unique_of ~kind ~queue ~args ~run_at:(run_time at delay) unique unique_key
  in
  C.find_opt Q.enqueue
    ( (kind.name, queue, args),
      ((priority, max_attempts), (at, delay)),
      ( Option.map fst key,
        Option.map (fun (_, states) -> text_array states) key,
        text_array (Option.value tags ~default:kind.tags),
        metadata_text metadata ) )

(* A thousand jobs to a statement. *)
let enqueue_many ?at ?delay ?(priority = 0) ?queue ?max_attempts ?tags
    ?(metadata = []) ?unique (module C : CONN) kind args =
  let at, delay = due "Errand.enqueue_many" at delay in
  let queue = Option.value queue ~default:kind.queue in
  let max_attempts = Option.value max_attempts ~default:kind.max_attempts in
  if max_attempts < 1 then
    invalid_arg "Errand.enqueue_many: max_attempts is under 1";
  let unique = match unique with Some u -> Some u | None -> kind.unique in
  let run_at = run_time at delay in
  let states =
    match unique with
    | Some u -> Some (text_array (unique_states_base @ u.also))
    | None -> None
  in
  let tags = text_array (Option.value tags ~default:kind.tags) in
  let metadata = metadata_text metadata in
  let rec chunks added = function
    | [] -> Lwt.return_ok added
    | args ->
        let rec take n acc = function
          | x :: rest when n > 0 -> take (n - 1) (x :: acc) rest
          | rest -> (List.rev acc, rest)
        in
        let now, later = take 1000 [] args in
        let encoded = List.map kind.encode now in
        let keys =
          List.map
            (fun args ->
              match unique_of ~kind ~queue ~args ~run_at unique None with
              | Some (key, _) -> key
              | None -> "")
            encoded
        in
        let* ids =
          C.collect_list Q.enqueue_many
            ( (kind.name, queue),
              ((priority, max_attempts), (at, delay)),
              (text_array encoded, text_array keys, states, tags, metadata) )
        in
        chunks (added + List.length ids) later
  in
  chunks 0 args

(* What workflows' tasks being run here recorded with Workflow.set_output,
   by job id, until the job is marked done. *)
let outputs : (int, string) Hashtbl.t = Hashtbl.create 16

module Workflow = struct
  type ignore = [ `Discarded | `Cancelled | `Deleted ]

  let ignore_name = function
    | `Discarded -> "discarded"
    | `Cancelled -> "cancelled"
    | `Deleted -> "deleted"

  type row = {
    name : string;
    kind : string;
    queue : string;
    args : string;
    priority : int;
    max_attempts : int;
    deps : string list;
    ignore : string list;
    condition : string option;
  }

  type t = {
    id : string;
    name : string option;
    stamp : int;
    ignore : ignore list;
    is_new : bool;
    existing : string list;  (** tasks in the table already *)
    mutable rows : row list;  (** to add; newest first *)
  }

  type task = { owner : int; task : string }

  let stamps = ref 0

  let random_id () =
    let r = Lazy.force rng in
    String.init 20 (fun _ ->
        "0123456789abcdefghijklmnopqrstuvwxyz".[Random.State.int r 36])

  let make ~id ~name ~ignore ~is_new ~existing =
    incr stamps;
    { id; name; stamp = !stamps; ignore; is_new; existing; rows = [] }

  let create ?id ?name ?(ignore = []) () =
    let id = match id with Some id -> id | None -> random_id () in
    make ~id ~name ~ignore ~is_new:true ~existing:[]

  let id (t : t) = t.id
  let name (task : task) = task.task

  let find t name =
    if
      List.mem name t.existing
      || List.exists (fun (r : row) -> r.name = name) t.rows
    then Some { owner = t.stamp; task = name }
    else None

  let add t ?(after = []) ?ignore ?condition ?(priority = 0) name
      (kind : _ kind) arg =
    let fail fmt =
      Printf.ksprintf invalid_arg ("Errand.Workflow.add: " ^^ fmt)
    in
    if name = "" || String.contains name '\031' then
      fail "bad task name %S" name;
    if find t name <> None then fail "two tasks named %s" name;
    List.iter
      (fun d ->
        if d.owner <> t.stamp then
          fail "%s waits for %s, a task of another workflow" name d.task)
      after;
    Option.iter
      (fun source ->
        match Cel.parse source with
        | Ok _ -> ()
        | Error e ->
            fail "the condition of %s:\n%s" name (Cel.format_error ~source e))
      condition;
    let ignore = Option.value ignore ~default:t.ignore in
    t.rows <-
      {
        name;
        kind = kind.name;
        queue = kind.queue;
        args = kind.encode arg;
        priority;
        max_attempts = kind.max_attempts;
        deps = List.sort_uniq compare (List.map (fun d -> d.task) after);
        ignore = List.sort_uniq compare (List.map ignore_name ignore);
        condition;
      }
      :: t.rows;
    { owner = t.stamp; task = name }

  module Q = struct
    open Caqti_request.Infix
    open Caqti_type

    let epoch col = Printf.sprintf "extract(epoch FROM %s)::float8" col

    let add =
      (t3
         (t3 string (option string) bool)
         (t4 string string string string)
         (t5 string string string string string)
      ->* int)
        "SELECT * FROM errand_workflow_add($1, $2, $3, $4::text[], $5::text[], \
         $6::text[], $7::text[], $8::int[], $9::int[], $10::text[], \
         $11::text[], $12::text[])"

    let header =
      (string ->? t4 string (option string) int float)
        ("SELECT id, name, attempt, " ^ epoch "created_at"
       ^ " FROM errand_workflows WHERE id = ?")

    let task_names =
      (string ->* string) "SELECT task FROM errand_jobs WHERE workflow_id = ?"

    let of_job =
      (int ->? string)
        "SELECT workflow_id FROM errand_jobs WHERE id = ? AND workflow_id IS \
         NOT NULL"

    (* A task's row: these columns, from errand_jobs as j. *)
    let task_columns =
      "j.id, j.task, j.kind, j.queue, j.state, j.attempt, j.max_attempts, \
       array_to_string(j.deps, chr(31)), array_to_string(j.ignore_deps, \
       chr(31)), j.blocked_by, j.output, j.condition, j.last_error, "
      ^ epoch "j.finished_at"

    let tasks_of =
      Printf.sprintf
        "SELECT %s FROM errand_jobs j WHERE j.workflow_id = ? ORDER BY j.id"
        task_columns

    (* What a job waits for, and with [$2] what that waits for, and so on. *)
    let deps_of =
      Printf.sprintf
        "WITH RECURSIVE me AS (SELECT workflow_id, deps FROM errand_jobs WHERE \
         id = $1 AND workflow_id IS NOT NULL), up(task) AS (SELECT \
         unnest(deps) FROM me UNION SELECT unnest(d.deps) FROM errand_jobs d, \
         me, up WHERE $2 AND d.workflow_id = me.workflow_id AND d.task = \
         up.task) SELECT %s FROM errand_jobs j, me WHERE j.workflow_id = \
         me.workflow_id AND j.task IN (SELECT task FROM up) ORDER BY j.id"
        task_columns

    let cancel =
      (string ->* int)
        "UPDATE errand_jobs SET state = 'cancelled', finished_at = now(), \
         last_error = 'its workflow was cancelled' WHERE workflow_id = ? AND \
         state IN ('pending', 'available') RETURNING id"

    let retry =
      (t3 string string bool ->! int) "SELECT errand_workflow_retry($1, $2, $3)"
  end

  let enqueue (module C : CONN) t =
    match List.rev t.rows with
    | [] -> Lwt.return_ok 0
    | rows ->
        let col f = text_array (List.map f rows) in
        let* ids =
          C.collect_list Q.add
            ( (t.id, t.name, t.is_new),
              ( col (fun r -> r.name),
                col (fun r -> r.kind),
                col (fun r -> r.queue),
                col (fun r -> r.args) ),
              ( col (fun r -> string_of_int r.priority),
                col (fun r -> string_of_int r.max_attempts),
                col (fun r -> String.concat "\031" r.deps),
                col (fun r -> String.concat "\031" r.ignore),
                col (fun r -> Option.value r.condition ~default:"") ) )
        in
        Lwt.return_ok (List.length ids)

  let extend ?(ignore = []) (module C : CONN) id =
    let* header = C.find_opt Q.header id in
    match header with
    | None -> Lwt.return_ok None
    | Some (id, name, _, _) ->
        let* existing = C.collect_list Q.task_names id in
        Lwt.return_ok (Some (make ~id ~name ~ignore ~is_new:false ~existing))

  let of_job ?ignore ((module C : CONN) as c) job =
    let* wf = C.find_opt Q.of_job job in
    match wf with None -> Lwt.return_ok None | Some id -> extend ?ignore c id

  let set_output (ctx : ctx) output = Hashtbl.replace outputs ctx.id output

  type task_info = {
    job : int;
    task : string;
    kind : string;
    queue : string;
    state : string;
    attempt : int;
    max_attempts : int;
    deps : string list;
    ignore : string list;
    blocked_by : string option;
    output : string option;
    condition : string option;
    last_error : string option;
    finished_at : float option;
  }

  let split s = if s = "" then [] else String.split_on_char '\031' s

  let task_info =
    let open Caqti_type in
    product
      (fun
        job
        task
        kind
        queue
        state
        attempt
        max_attempts
        deps
        ignore
        blocked_by
        output
        condition
        last_error
        finished_at
      ->
        {
          job;
          task;
          kind;
          queue;
          state;
          attempt;
          max_attempts;
          deps = split deps;
          ignore = split ignore;
          blocked_by;
          output;
          condition;
          last_error;
          finished_at;
        })
    @@ proj int (fun t -> t.job)
    @@ proj string (fun t -> t.task)
    @@ proj string (fun t -> t.kind)
    @@ proj string (fun t -> t.queue)
    @@ proj string (fun t -> t.state)
    @@ proj int (fun t -> t.attempt)
    @@ proj int (fun t -> t.max_attempts)
    @@ proj string (fun t -> String.concat "\031" t.deps)
    @@ proj string (fun t -> String.concat "\031" t.ignore)
    @@ proj (option string) (fun t -> t.blocked_by)
    @@ proj (option string) (fun t -> t.output)
    @@ proj (option string) (fun t -> t.condition)
    @@ proj (option string) (fun t -> t.last_error)
    @@ proj (option float) (fun t -> t.finished_at)
    @@ proj_end

  let tasks_q = Caqti_request.Infix.(Caqti_type.string ->* task_info) Q.tasks_of

  let deps_q =
    Caqti_request.Infix.(Caqti_type.(t2 int bool) ->* task_info) Q.deps_of

  type info = {
    id : string;
    name : string option;
    attempt : int;
    created_at : float;
    tasks : task_info list;
  }

  let load (module C : CONN) id =
    let* header = C.find_opt Q.header id in
    match header with
    | None -> Lwt.return_ok None
    | Some (id, name, attempt, created_at) ->
        let* tasks = C.collect_list tasks_q id in
        Lwt.return_ok (Some { id; name; attempt; created_at; tasks })

  let deps ?(recursive = false) (module C : CONN) job =
    C.collect_list deps_q (job, recursive)

  let output c ~job name =
    let* ds = deps c job in
    Lwt.return_ok
      (Option.bind
         (List.find_opt (fun (d : task_info) -> d.task = name) ds)
         (fun d -> d.output))

  module Output = struct
    type 'o t = {
      encode : 'o -> string;
      decode : string -> ('o, string) result;
    }

    let make ~encode ~decode = { encode; decode }
    let string = { encode = Fun.id; decode = Result.ok }

    let yojson to_json of_json =
      {
        encode = (fun o -> Yojson.Safe.to_string (to_json o));
        decode =
          (fun s ->
            match Yojson.Safe.from_string s with
            | json -> of_json json
            | exception Yojson.Json_error e -> Error e);
      }

    let json = yojson Fun.id Result.ok
    let set ctx t o = set_output ctx (t.encode o)

    let get_in c (ctx : ctx) t name =
      output c ~job:ctx.id name >|= function
      | Error e -> Error (`Retry ("the database: " ^ Caqti_error.show e))
      | Ok None -> Ok None
      | Ok (Some s) -> (
          match t.decode s with
          | Ok o -> Ok (Some o)
          | Error m ->
              Error
                (`Discard
                   (Printf.sprintf "the output of %s can't be read: %s" name m))
          )

    let get db ctx t name =
      db.use (fun c -> get_in c ctx t name >|= Result.ok) >|= function
      | Ok r -> r
      | Error e -> Error (`Retry ("the database: " ^ Caqti_error.show e))
  end

  type summary = {
    id : string;
    name : string option;
    attempt : int;
    created_at : float;
    counts : (string * int) list;
  }

  let summaries_q =
    Caqti_request.Infix.(
      Caqti_type.(
        int ->* t2 (t4 string (option string) int float) (t3 string string unit)))
      ("SELECT w.id, w.name, w.attempt, " ^ Q.epoch "w.created_at"
     ^ ", coalesce(string_agg(c.state, chr(31) ORDER BY c.state), ''), \
        coalesce(string_agg(c.n::text, chr(31) ORDER BY c.state), ''), NULL \
        FROM errand_workflows w LEFT JOIN (SELECT workflow_id, state, count(*) \
        AS n FROM errand_jobs WHERE workflow_id IS NOT NULL GROUP BY \
        workflow_id, state) c ON c.workflow_id = w.id GROUP BY w.id ORDER BY \
        w.created_at DESC, w.id LIMIT ?")

  let list ?(limit = 50) (module C : CONN) =
    let* rows = C.collect_list summaries_q limit in
    Lwt.return_ok
      (List.map
         (fun ((id, name, attempt, created_at), (states, ns, ())) ->
           {
             id;
             name;
             attempt;
             created_at;
             counts =
               List.combine (split states) (List.map int_of_string (split ns));
           })
         rows)

  let cancel (module C : CONN) id =
    C.collect_list Q.cancel id |> Lwt_result.map List.length

  type retry_mode = [ `All | `Failed | `Failed_and_downstream ]

  let retry ?(mode = `All) ?(reset_history = false) (module C : CONN) id =
    let mode =
      match mode with
      | `All -> "all"
      | `Failed -> "failed"
      | `Failed_and_downstream -> "failed_and_downstream"
    in
    let* n = C.find Q.retry (id, mode, reset_history) in
    Lwt.return_ok
      (match n with
      | -2 -> `No_such_workflow
      | -1 -> `Still_running
      | n -> `Retried n)
end

(* ---------- running one job ---------- *)

(* A job as a worker took it. *)
type taken = {
  id : int;
  kind : string;
  condition : string option;  (** a workflow's task's *)
  args : string;
  attempt : int;
  max_attempts : int;
  queue : string;
  tags : string list;
  metadata : (string * Yojson.Safe.t) list;
}

let ctx_of (t : taken) : ctx =
  {
    id = t.id;
    kind = t.kind;
    attempt = t.attempt;
    max_attempts = t.max_attempts;
    queue = t.queue;
    tags = t.tags;
    metadata = t.metadata;
  }

type middleware =
  ctx -> (unit -> (unit, error) result Lwt.t) -> (unit, error) result Lwt.t

(* The first is outermost. *)
let wrap middleware ctx run =
  List.fold_right (fun m inner () -> m ctx inner) middleware run ()

type event_outcome =
  [ `Completed
  | `Retried of string
  | `Discarded of string
  | `Snoozed of float
  | `Cancelled of string
  | `Lost
  | `Stopped ]

type event = { job : ctx; outcome : event_outcome; duration : float }

(* What became of a job.
   - [`Done]: it finished, and that is still to be recorded.
   - [`Recorded]: it finished in a transaction that also marked it done.
   - [`Lost]: it finished in a transaction, but another worker had taken the
     job by then, so the transaction was rolled back.
   - [`Dropped]: it was cancelled, as the worker stopped or lost its lease;
     nothing is recorded here. *)
type outcome =
  [ `Done
  | `Recorded
  | `Lost
  | `Retry of string
  | `Discard of string
  | `Snooze of float
  | `Skip of string
  | `Dropped ]

(* Waits for the job's own promise, under the kind's timeout.

   A timeout cancels the promise and then still waits for it: a job that
   takes the cancellation ends there and is retried; one that can't be
   cancelled (it is computing, or waiting on something Lwt can't interrupt)
   runs on to its end, and is recorded as whatever it then says. Giving the
   job to another worker while this one is still running it would run it
   twice at once. *)
let await (k : _ kind) (t : taken) (work : (unit, error) result Lwt.t) :
    outcome Lwt.t =
  let settled () =
    Lwt.try_bind
      (fun () -> work)
      (function
        | Ok () -> Lwt.return `Done
        | Error (`Retry m) -> Lwt.return (`Retry m)
        | Error (`Discard m) -> Lwt.return (`Discard m)
        | Error (`Snooze s) -> Lwt.return (`Snooze s))
      (function
        | Lwt.Canceled -> Lwt.return `Dropped
        | e -> Lwt.return (`Retry (Printexc.to_string e)))
  in
  match k.timeout with
  | None -> settled ()
  | Some seconds ->
      let timer = Lwt_unix.sleep seconds in
      let ended =
        Lwt.catch (fun () -> work >|= ignore) (fun _ -> Lwt.return_unit)
      in
      Lwt.choose [ ended; timer ] >>= fun () ->
      if Lwt.state work <> Lwt.Sleep then (
        Lwt.cancel timer;
        settled ())
      else (
        Lwt.cancel work;
        settled () >|= function
        | `Dropped ->
            `Retry (Printf.sprintf "timed out after %g seconds" seconds)
        | other ->
            Log.warn (fun m ->
                m
                  "%s #%d: ran past its timeout of %gs: it couldn't be \
                   cancelled"
                  t.kind t.id seconds);
            other)

let attempt_job db ~worker ~middleware (Handler (k, run)) (t : taken) :
    outcome Lwt.t =
  match k.decode t.args with
  | Error m -> Lwt.return (`Discard ("its argument can't be read: " ^ m))
  | Ok arg -> (
      let ctx = ctx_of t in
      let wrapped f = Lwt.apply (fun () -> wrap middleware ctx f) () in
      match run with
      | Plain f -> await k t (wrapped (fun () -> f ctx arg))
      | In_transaction f -> (
          (* The job's work and the mark that it is done are committed
             together, or not at all. The mark is only made by the worker
             that still holds the job: if the lease was lost, another worker
             is running it, and this one's work is undone. *)
          db.use (fun ((module C : CONN) as c) ->
              let* () = C.start () in
              await k t (wrapped (fun () -> f ctx c arg)) >>= function
              | `Done -> (
                  C.collect_list Q.complete
                    (t.id, worker, Hashtbl.find_opt outputs t.id)
                  >>= function
                  | Ok (_ :: _) ->
                      let* () = C.commit () in
                      Lwt.return_ok `Recorded
                  | Ok [] ->
                      let* () = C.rollback () in
                      Lwt.return_ok `Lost
                  | Error e -> C.rollback () >|= fun _ -> Error e)
              | other ->
                  let* () = C.rollback () in
                  Lwt.return_ok other)
          >|= function
          | Ok outcome -> outcome
          | Error e -> `Retry ("the database: " ^ Caqti_error.show e)))

(* Records what became of a job, and says what that was: the state the job
   was left in decides it (a retry may have used the last attempt, or found
   the job's cancelling asked for). None: nothing was recorded here. *)
let settle db ~worker registry (t : taken) (outcome : outcome) :
    (event_outcome option, _) result Lwt.t =
  let as_event m = function
    | Some "cancelled" -> Some (`Cancelled m)
    | Some "discarded" -> Some (`Discarded m)
    | Some _ -> Some (`Retried m)
    | None -> Some `Lost
  in
  db.use (fun (module C : CONN) ->
      match outcome with
      | `Done ->
          let* ids =
            C.collect_list Q.complete
              (t.id, worker, Hashtbl.find_opt outputs t.id)
          in
          Lwt.return_ok (Some (if ids = [] then `Lost else `Completed))
      | `Retry m ->
          let delay =
            match Hashtbl.find_opt registry t.kind with
            | Some (Handler (k, _)) -> Float.max 0. (k.backoff t.attempt)
            | None -> default_backoff t.attempt
          in
          C.find_opt Q.retry ((delay, m), (t.id, worker))
          |> Lwt_result.map (as_event m)
      | `Discard m ->
          C.find_opt Q.discard (m, t.id, worker) |> Lwt_result.map (as_event m)
      | `Snooze s ->
          C.find_opt Q.snooze (Float.max 0. s, t.id, worker)
          |> Lwt_result.map (function
            | Some "cancelled" -> Some (`Cancelled "cancelled while running")
            | Some _ -> Some (`Snoozed s)
            | None -> Some `Lost)
      | `Skip m ->
          C.find_opt Q.skip (m, t.id, worker)
          |> Lwt_result.map (function
            | Some _ -> Some (`Cancelled m)
            | None -> Some `Lost)
      | `Recorded -> Lwt.return_ok (Some `Completed)
      | `Lost -> Lwt.return_ok (Some `Lost)
      | `Dropped -> Lwt.return_ok (Some `Stopped))

(* What a condition sees: [deps], each task the task waits for by name, as
   [{"state": ..., "output": ...}]. An output that is JSON is read as JSON;
   any other is a string; none is null. *)
let condition_vars (ds : Workflow.task_info list) =
  let output = function
    | None -> Cel.Value.Null
    | Some s -> (
        match Yojson.Basic.from_string s with
        | json -> Cel.Value.of_json json
        | exception Yojson.Json_error _ -> Cel.Value.String s)
  in
  let deps =
    Cel.Value.map
      (List.map
         (fun (d : Workflow.task_info) ->
           ( Cel.Value.String d.task,
             Cel.Value.map
               [
                 (String "state", String d.state);
                 (String "output", output d.output);
               ] ))
         ds)
  in
  function "deps" -> Some deps | _ -> None

(* Whether a workflow's task is to run. Its dependencies are all finished, so
   the answer won't change: a condition that can't be evaluated discards the
   task. *)
let check_condition db (t : taken) source =
  db.use (fun c -> Workflow.deps c t.id) >|= function
  | Error e -> `Retry ("the database: " ^ Caqti_error.show e)
  | Ok ds -> (
      match Cel.evaluate ~vars:(condition_vars ds) source with
      | Ok (Cel.Value.Bool true) -> `Run
      | Ok (Cel.Value.Bool false) ->
          `Skip ("skipped: its condition is false: " ^ source)
      | Ok v ->
          `Discard
            (Printf.sprintf "its condition gave %s, not a bool: %s"
               (Cel.Value.type_name v) source)
      | Error e -> `Discard ("its condition: " ^ Cel.format_error ~source e))

(* Runs a job and records what became of it. Never fails: a database that
   can't take the record is logged, and the job comes back when its lease
   runs out. *)
let run_one ?(middleware = []) ?(cancelled = fun _ -> false)
    ?(on_event = ignore) db ~worker registry (t : taken) =
  Lwt.finalize
    (fun () ->
      let started = Unix.gettimeofday () in
      (match Hashtbl.find_opt registry t.kind with
        | Some handler -> (
            (match t.condition with
              | None -> Lwt.return `Run
              | Some source -> check_condition db t source)
            >>= function
            | `Run -> attempt_job db ~worker ~middleware handler t
            | #outcome as o -> Lwt.return o)
        | None ->
            (* Another deployment's, perhaps: it waits, as a failed job does, for
             a worker that has it; and if none ever does, it ends up discarded,
             where it is seen, rather than waiting for ever. *)
            Lwt.return (`Retry "no worker here handles this kind of job"))
      >>= fun outcome ->
      (* A job stopped because its cancelling was asked for is recorded, as a
         failure the database turns into cancelled; any other job stopped here is
         left for another worker. *)
      let outcome =
        match outcome with
        | `Dropped when cancelled t.id -> `Retry "cancelled while running"
        | o -> o
      in
      let ms = (Unix.gettimeofday () -. started) *. 1000. in
      (match outcome with
      | `Done | `Recorded ->
          Log.debug (fun m -> m "%s #%d: done in %.0fms" t.kind t.id ms)
      | `Retry e ->
          Log.warn (fun m ->
              m "%s #%d: attempt %d of %d failed after %.0fms: %s" t.kind t.id
                t.attempt t.max_attempts ms e)
      | `Discard e ->
          Log.warn (fun m -> m "%s #%d: discarded: %s" t.kind t.id e)
      | `Snooze s -> Log.debug (fun m -> m "%s #%d: again in %gs" t.kind t.id s)
      | `Skip e -> Log.debug (fun m -> m "%s #%d: %s" t.kind t.id e)
      | `Lost ->
          Log.warn (fun m ->
              m
                "%s #%d: another worker had taken it: what it did was rolled \
                 back"
                t.kind t.id)
      | `Dropped -> Log.debug (fun m -> m "%s #%d: cancelled" t.kind t.id));
      settle db ~worker registry t outcome >|= fun result ->
      match result with
      | Ok None -> ()
      | Ok (Some outcome) -> (
          try on_event { job = ctx_of t; outcome; duration = ms /. 1000. }
          with e ->
            Log.warn (fun m ->
                m "%s #%d: a subscriber failed: %s" t.kind t.id
                  (Printexc.to_string e)))
      | Error e ->
          Log.warn (fun m ->
              m "%s #%d: what became of it couldn't be recorded: %s" t.kind t.id
                (Caqti_error.show e)))
    (fun () ->
      Hashtbl.remove outputs t.id;
      Lwt.return_unit)

let registry_of handlers =
  let registry = Hashtbl.create 16 in
  List.iter
    (fun (Handler (k, _) as h) ->
      if Hashtbl.mem registry k.name then
        invalid_arg ("Errand: two handlers for the kind " ^ k.name);
      Hashtbl.replace registry k.name h)
    handlers;
  registry

let queues_of handlers =
  List.fold_left
    (fun acc (Handler (k, _)) ->
      if List.mem k.queue acc then acc else acc @ [ k.queue ])
    [] handlers

let split_tags s = if s = "" then [] else String.split_on_char '\031' s

let metadata_of_text s =
  match Yojson.Safe.from_string s with
  | `Assoc fields -> fields
  | _ | (exception Yojson.Json_error _) -> []

let claim db ~worker ~lease queue limit =
  db.use (fun (module C : CONN) ->
      C.collect_list Q.claim ((worker, lease), (queue, limit)))
  |> Lwt_result.map
       (List.map
          (fun
            ( (id, kind, condition),
              (args, attempt, max_attempts, (tags, metadata)) )
          ->
            {
              id;
              kind;
              condition;
              args;
              attempt;
              max_attempts;
              queue;
              tags = split_tags tags;
              metadata = metadata_of_text metadata;
            }))

(* A name for whoever holds a job. *)
let new_worker_id () =
  let r = Lazy.force rng in
  Printf.sprintf "%d-%08x%08x" (Unix.getpid ()) (Random.State.bits r)
    (Random.State.bits r)

(* ---------- schedules ---------- *)

type periodic =
  | Periodic : {
      name : string;
      cron : Cron.t;
      kind : 'a kind;
      arg : 'a;
    }
      -> periodic

let periodic ~name ~cron kind arg =
  match Cron.parse cron with
  | Ok cron -> Periodic { name; cron; kind; arg }
  | Error m -> invalid_arg ("Errand.periodic: " ^ m)

(* Enqueues the schedules due in the minute [now] is in, each once however
   many workers ask: claiming the tick and adding the job are one
   transaction. *)
let enqueue_due db periodics now =
  let minute = Float.of_int (int_of_float now / 60 * 60) in
  let tm = Unix.gmtime minute in
  Lwt_list.iter_s
    (fun (Periodic p) ->
      if not (Cron.matches p.cron tm) then Lwt.return_unit
      else
        db.use (fun ((module C : CONN) as c) ->
            C.with_transaction (fun () ->
                let* claimed = C.find_opt Q.tick (p.name, minute) in
                match claimed with
                | None -> Lwt.return_ok ()
                | Some _ ->
                    let* _ = enqueue c p.kind p.arg in
                    Log.debug (fun m -> m "schedule %s: enqueued" p.name);
                    Lwt.return_ok ()))
        >|= function
        | Ok () -> ()
        | Error e ->
            Log.warn (fun m ->
                m "schedule %s: couldn't be enqueued: %s" p.name
                  (Caqti_error.show e)))
    periodics

(* ---------- hearing of new jobs ----------

   A connection of its own, outside Caqti (which can't receive
   notifications), that LISTENs on errand_jobs, where each notification
   names a queue with a job that can run now, and errand_cancel, where each
   names a running job whose cancelling was asked for. [on_notify] is told
   each, with its channel. The connection is
   kept open for as long as the worker runs, and made again when it fails:
   once it is (back) up, [wake_all] is told, since notifications sent while
   it was down are lost. A connection that stops answering without closing
   is found out by a query every [check] seconds. *)

module Listener = struct
  exception Gone of string

  let channels = [ "errand_jobs"; "errand_cancel" ]

  let wrap_fd (c : Postgresql.connection) =
    Lwt_unix.of_unix_file_descr ~blocking:false ~set_flags:false c#socket_descr

  (* [fd] ready to read, or [timeout] seconds passed: false. *)
  let readable_fd ?timeout fd =
    let ready = Lwt_unix.wait_read fd >|= fun () -> true in
    match timeout with
    | None -> ready
    | Some s -> Lwt.pick [ ready; (Lwt_unix.sleep s >|= fun () -> false) ]

  let readable ?timeout c = readable_fd ?timeout (wrap_fd c)
  let writable_fd fd = Lwt_unix.wait_write fd
  let writable c = writable_fd (wrap_fd c)

  let connect conninfo =
    let c = new Postgresql.connection ~conninfo ~startonly:true () in
    let rec poll = function
      | Postgresql.Polling_ok -> Lwt.return c
      | Polling_failed ->
          let msg = c#error_message in
          (try c#finish with _ -> ());
          Lwt.fail (Gone (String.trim msg))
      | Polling_reading -> readable c >>= fun _ -> poll c#connect_poll
      | Polling_writing -> writable c >>= fun () -> poll c#connect_poll
    in
    poll Polling_writing

  (* Hands each notification that has come in to [on_notify]. *)
  let take_notifications (c : Postgresql.connection) on_notify =
    let rec go () =
      match c#notifies with
      | Some n ->
          on_notify n.Postgresql.Notification.name n.extra;
          go ()
      | None -> ()
    in
    go ()

  (* Sends [sql] and reads its results, handing on the notifications that
     come in meanwhile; [Gone] if there is no answer within [timeout]. *)
  let query ~timeout (c : Postgresql.connection) fd on_notify sql =
    c#send_query sql;
    let deadline = Unix.gettimeofday () +. timeout in
    let rec flush () =
      if c#flush = Postgresql.Successful then Lwt.return_unit
      else writable_fd fd >>= flush
    in
    let rec results () =
      c#consume_input;
      take_notifications c on_notify;
      if c#is_busy then
        let left = deadline -. Unix.gettimeofday () in
        if left <= 0. then Lwt.fail (Gone "no answer from the database")
        else readable_fd ~timeout:left fd >>= fun _ -> results ()
      else
        let rec drain () =
          match c#get_result with
          | None -> Lwt.return_unit
          | Some r -> (
              match r#status with
              | Postgresql.Command_ok | Tuples_ok -> drain ()
              | _ -> Lwt.fail (Gone (String.trim r#error)))
        in
        drain ()
    in
    flush () >>= results

  (* Listens until [stop] is resolved, which ends it wherever it is. *)
  let run ~conninfo ~check ~stop ~on_notify ~wake_all =
    let listening = ref false in
    let session () =
      connect conninfo >>= fun c ->
      Lwt.finalize
        (fun () ->
          c#set_nonblocking true;
          let fd = wrap_fd c in
          query ~timeout:check c fd on_notify
            ("SET application_name = 'errand listener'; "
            ^ String.concat "; " (List.map (fun ch -> "LISTEN " ^ ch) channels)
            )
          >>= fun () ->
          listening := true;
          Log.debug (fun m -> m "listening on %s" (String.concat ", " channels));
          wake_all ();
          let rec hear () =
            readable_fd ~timeout:check fd >>= fun ready ->
            if ready then (
              c#consume_input;
              take_notifications c on_notify;
              if c#status = Postgresql.Bad then
                Lwt.fail (Gone "the connection was closed")
              else hear ())
            else query ~timeout:check c fd on_notify "SELECT 1" >>= hear
          in
          hear ())
        (fun () ->
          (try c#finish with _ -> ());
          Lwt.return_unit)
    in
    let rec again delay =
      listening := false;
      Lwt.catch session (function
        | Lwt.Canceled as e -> Lwt.fail e (* stopped *)
        | e ->
            let msg =
              match e with
              | Gone m -> m
              | Postgresql.Error e -> Postgresql.string_of_error e
              | e -> Printexc.to_string e
            in
            Log.warn (fun m ->
                m "can't listen for new jobs (polling meanwhile): %s" msg);
            (* After a connection that worked, try again soon. *)
            let delay = if !listening then 1. else delay in
            Lwt_unix.sleep delay >>= fun () ->
            again (Float.min 30. (delay *. 2.)))
    in
    Lwt.pick [ stop; again 1. ]
end

(* ---------- the worker ---------- *)

module Worker = struct
  type t = {
    db : db;
    id : string;
    queues : (string * int) list;
    registry : (string, handler) Hashtbl.t;
    periodics : periodic list;
    poll : float;
    listen : string option;
    middleware : middleware list;
    mutable subscribers : (int * (event -> unit)) list;
    mutable next_subscriber : int;
    cancelling : (int, unit) Hashtbl.t; (* running jobs asked to stop *)
    mutable leader : bool;
    woken : (string, bool ref) Hashtbl.t; (* by queue: a job was announced *)
    wake : (string, unit Lwt_condition.t) Hashtbl.t; (* by queue *)
    lease : float;
    shutdown_timeout : float;
    retention : float;
    cancelled_retention : float;
    discarded_retention : float option;
    mutable stopping : bool;
    mutable last_beat : float; (* when the leases were last extended *)
    mutable last_minute : float; (* the last minute schedules were looked at *)
    stop_now : unit Lwt.t; (* resolved by [stop] *)
    stopper : unit Lwt.u;
    running : (int, unit Lwt.t) Hashtbl.t; (* by job id *)
    counts : (string, int ref) Hashtbl.t; (* running, by queue *)
    slot_freed : (string, unit Lwt_condition.t) Hashtbl.t; (* by queue *)
    mutable loops : unit Lwt.t;
    finished : unit Lwt.t; (* resolved when [stop] is through *)
    finisher : unit Lwt.u;
  }

  let create ?queues ?(periodic = []) ?(poll = 1.) ?listen ?(middleware = [])
      ?(lease = 60.) ?(shutdown_timeout = 30.) ?(retention = 7. *. 86400.)
      ?cancelled_retention ?discarded_retention db jobs =
    if not (poll > 0.) then invalid_arg "Errand.Worker.create: poll is not > 0";
    if not (lease > 0.) then
      invalid_arg "Errand.Worker.create: lease is not > 0";
    if not (shutdown_timeout >= 0.) then
      invalid_arg "Errand.Worker.create: shutdown_timeout is negative";
    if not (retention >= 0.) then
      invalid_arg "Errand.Worker.create: retention is negative";
    let queues =
      match queues with
      | Some qs -> qs
      | None -> List.map (fun q -> (q, 10)) (queues_of jobs)
    in
    List.iter
      (fun (q, n) ->
        if n < 1 then
          invalid_arg ("Errand.Worker.create: queue " ^ q ^ " runs no jobs"))
      queues;
    let stop_now, stopper = Lwt.wait () in
    let finished, finisher = Lwt.wait () in
    let counts = Hashtbl.create 8 in
    let woken = Hashtbl.create 8 in
    let wake = Hashtbl.create 8 in
    let slot_freed = Hashtbl.create 8 in
    List.iter
      (fun (q, _) ->
        Hashtbl.replace counts q (ref 0);
        Hashtbl.replace woken q (ref false);
        Hashtbl.replace wake q (Lwt_condition.create ());
        Hashtbl.replace slot_freed q (Lwt_condition.create ()))
      queues;
    {
      db;
      id = new_worker_id ();
      queues;
      registry = registry_of jobs;
      periodics = periodic;
      poll;
      listen;
      middleware;
      subscribers = [];
      next_subscriber = 0;
      cancelling = Hashtbl.create 8;
      leader = false;
      woken;
      wake;
      lease;
      shutdown_timeout;
      retention;
      cancelled_retention = Option.value cancelled_retention ~default:retention;
      discarded_retention;
      stopping = false;
      last_beat = Unix.gettimeofday ();
      last_minute = 0.;
      stop_now;
      stopper;
      running = Hashtbl.create 32;
      counts;
      slot_freed;
      loops = Lwt.return_unit;
      finished;
      finisher;
    }

  (* Waits so long, or until the worker is told to stop. [Lwt.pick] cancels the
     sleep timer when [stop_now] wins; [Lwt.protected] keeps [stop_now] intact. *)
  let pause t seconds =
    Lwt.pick [ Lwt_unix.sleep seconds; Lwt.protected t.stop_now ]

  let warn_db what e = Log.warn (fun m -> m "%s: %s" what (Caqti_error.show e))

  let start t (taken : taken) =
    let count = Hashtbl.find t.counts taken.queue in
    let slot = Hashtbl.find t.slot_freed taken.queue in
    incr count;
    let p =
      (* Not started before it is in [running]. *)
      Lwt.pause () >>= fun () ->
      Lwt.finalize
        (fun () ->
          run_one t.db ~worker:t.id t.registry taken ~middleware:t.middleware
            ~cancelled:(Hashtbl.mem t.cancelling) ~on_event:(fun e ->
              List.iter (fun (_, f) -> f e) t.subscribers))
        (fun () ->
          decr count;
          Hashtbl.remove t.running taken.id;
          Hashtbl.remove t.cancelling taken.id;
          Lwt_condition.broadcast slot ();
          Lwt.return_unit)
    in
    Hashtbl.replace t.running taken.id p;
    (* A cancelled job is the worker stopping, not a failure. *)
    Lwt.async (fun () -> Lwt.catch (fun () -> p) (fun _ -> Lwt.return_unit))

  (* A job was announced in [queue]: its loop looks again now, or as soon as
     it is through with what it is doing. Many at once are one look. *)
  let wake t queue =
    match Hashtbl.find_opt t.woken queue with
    | Some flag ->
        flag := true;
        Lwt_condition.broadcast (Hashtbl.find t.wake queue) ()
    | None -> ()

  let wake_all t = List.iter (fun (q, _) -> wake t q) t.queues

  (* Until [queue] is woken. *)
  let rec woken t queue =
    if !(Hashtbl.find t.woken queue) then Lwt.return_unit
    else
      Lwt_condition.wait (Hashtbl.find t.wake queue) >>= fun () -> woken t queue

  (* One queue: take as many jobs as there is room for, then wait for the
     poll interval, or less if a job finishes or one is announced. *)
  let rec queue_loop t (queue, limit) =
    if t.stopping then Lwt.return_unit
    else
      let free = limit - !(Hashtbl.find t.counts queue) in
      (if free <= 0 then Lwt.return 0
       else (
         (* What is announced from here on is for the next look. *)
         Hashtbl.find t.woken queue := false;
         claim t.db ~worker:t.id ~lease:t.lease queue free >|= function
         | Ok taken ->
             List.iter (start t) taken;
             List.length taken
         | Error e ->
             warn_db ("queue " ^ queue ^ ": couldn't take jobs") e;
             0))
      >>= fun took ->
      let slot = Hashtbl.find t.slot_freed queue in
      (* A full batch may have left more behind: look again once there is
         room. Otherwise the queue was emptied, and is looked at next poll,
         or when a job is announced. [Lwt.pick] cancels the losing timers and
         condition waiters so they don't accumulate. *)
      (if took > 0 && took = free then
         Lwt.pick [ Lwt_condition.wait slot; Lwt.protected t.stop_now ]
       else
         Lwt.pick
           [
             Lwt_unix.sleep t.poll;
             Lwt_condition.wait slot;
             woken t queue;
             Lwt.protected t.stop_now;
           ])
      >>= fun () -> queue_loop t (queue, limit)

  (* Everything that isn't running jobs: keeping this worker's leases,
     freeing the jobs of workers that are gone, schedules, old rows. *)
  let cancel t id = Option.iter Lwt.cancel (Hashtbl.find_opt t.running id)

  (* A job running here whose cancelling was asked for: stopped, and
     recorded as cancelled. *)
  let cancel_requested t id =
    if Hashtbl.mem t.running id && not (Hashtbl.mem t.cancelling id) then (
      Log.debug (fun m -> m "job #%d: cancelling, as asked" id);
      Hashtbl.replace t.cancelling id ();
      cancel t id)

  type subscription = unit -> unit

  let subscribe t f =
    let n = t.next_subscriber in
    t.next_subscriber <- n + 1;
    t.subscribers <- t.subscribers @ [ (n, f) ];
    fun () -> t.subscribers <- List.filter (fun (m, _) -> m <> n) t.subscribers

  let unsubscribe s = s ()
  let is_leader t = t.leader

  (* Extends the leases of the jobs running here. A job the database no
     longer counts as this worker's has been given to another, so it is
     cancelled here; and when the database hasn't answered for a whole
     lease, that is every job. *)
  let keep_leases t now =
    let held = Hashtbl.fold (fun id _ acc -> id :: acc) t.running [] in
    if held = [] then (
      t.last_beat <- now;
      Lwt.return_unit)
    else
      t.db.use (fun (module C : CONN) ->
          C.collect_list Q.heartbeat (t.lease, t.id))
      >|= function
      | Ok still ->
          t.last_beat <- now;
          List.iter
            (fun (id, requested) -> if requested then cancel_requested t id)
            still;
          let still = List.map fst still in
          List.iter
            (fun id ->
              if not (List.mem id still) then (
                Log.warn (fun m ->
                    m "job #%d: its lease was lost; cancelled here" id);
                cancel t id))
            held
      | Error e ->
          warn_db "leases couldn't be extended" e;
          if now -. t.last_beat > t.lease then (
            Log.warn (fun m ->
                m
                  "no word from the database for a whole lease: %d jobs \
                   cancelled here"
                  (List.length held));
            List.iter (cancel t) held)

  (* The schedules due since they were last looked at, by the database's
     clock: the one every worker shares, and the one a job's run_at is on. *)
  let schedules t =
    if t.periodics = [] then Lwt.return_unit
    else
      t.db.use (fun (module C : CONN) -> C.find Q.now ()) >>= function
      | Error e ->
          warn_db "schedules couldn't be looked at" e;
          Lwt.return_unit
      | Ok now ->
          let minute = Float.of_int (int_of_float now / 60 * 60) in
          (* A look that came late makes up the minutes it missed, a few. *)
          let from =
            (* The first look: this minute, and none before it. *)
            if t.last_minute = 0. then minute
            else Float.max (t.last_minute +. 60.) (minute -. 300.)
          in
          let rec each m =
            if m > minute then Lwt.return_unit
            else enqueue_due t.db t.periodics m >>= fun () -> each (m +. 60.)
          in
          each from >|= fun () -> t.last_minute <- minute

  (* Everything that isn't running jobs: keeping this worker's leases,
     freeing the jobs of workers that are gone, schedules, old rows. *)
  let upkeep_loop t =
    let beat = Float.min (t.lease /. 3.) 10. in
    let last_prune = ref 0. in
    (* Takes or keeps the leadership, for three beats. *)
    let elect () =
      t.db.use (fun (module C : CONN) -> C.find_opt Q.elect (t.id, 3. *. beat))
      >|= function
      | Ok held ->
          let leader = held <> None in
          if leader <> t.leader then
            Log.debug (fun m ->
                m "worker %s: %s" t.id
                  (if leader then "leading" else "no longer leading"));
          t.leader <- leader
      | Error e ->
          (* It may be leading still, as far as the others know: it does the
             leader's work once it hears that it is. *)
          t.leader <- false;
          warn_db "the leadership couldn't be looked at" e
    in
    let rescue () =
      t.db.use (fun (module C : CONN) -> C.collect_list Q.rescue ())
      >|= function
      | Ok [] -> ()
      | Ok ids ->
          Log.warn (fun m ->
              m "%d jobs freed from a worker that stopped answering"
                (List.length ids))
      | Error e -> warn_db "lost jobs couldn't be looked for" e
    in
    let prune now =
      if now -. !last_prune < 600. then Lwt.return_unit
      else (
        last_prune := now;
        let ages =
          (t.retention, t.cancelled_retention, t.discarded_retention)
        in
        let rec batches () =
          t.db.use (fun (module C : CONN) -> C.collect_list Q.prune ages)
          >>= function
          | Ok ids when List.length ids >= 5000 -> batches ()
          | Ok _ -> Lwt.return_ok ()
          | Error e -> Lwt.return_error e
        in
        let rec workflow_batches () =
          t.db.use (fun (module C : CONN) ->
              C.collect_list Q.prune_workflows ages)
          >>= function
          | Ok ids when List.length ids >= 500 -> workflow_batches ()
          | Ok _ -> Lwt.return_ok ()
          | Error e -> Lwt.return_error e
        in
        ( batches () >>= function
          | Error e -> Lwt.return_error e
          | Ok () -> workflow_batches () )
        >|= function
        | Ok _ -> ()
        | Error e -> warn_db "old jobs couldn't be deleted" e)
    in
    let rec loop () =
      if t.stopping then Lwt.return_unit
      else
        let now = Unix.gettimeofday () in
        keep_leases t now >>= fun () ->
        elect () >>= fun () ->
        (if t.leader then rescue () >>= fun () -> prune now else Lwt.return_unit)
        >>= fun () ->
        schedules t >>= fun () -> pause t beat >>= loop
    in
    loop ()

  let listen_loop t =
    match t.listen with
    | None -> Lwt.return_unit
    | Some conninfo ->
        Listener.run ~conninfo
          ~check:(Float.max 5. (Float.min t.lease 30.))
          ~stop:t.stop_now
          ~on_notify:(fun channel payload ->
            match channel with
            | "errand_jobs" -> wake t payload
            | "errand_cancel" ->
                Option.iter (cancel_requested t) (int_of_string_opt payload)
            | _ -> ())
          ~wake_all:(fun () -> wake_all t)

  let run t =
    t.loops <-
      Lwt.join
        (upkeep_loop t :: listen_loop t :: List.map (queue_loop t) t.queues);
    t.loops >>= fun () -> t.finished

  let stop t =
    if t.stopping then t.finished
    else (
      t.stopping <- true;
      Lwt.wakeup_later t.stopper ();
      Hashtbl.iter (fun _ c -> Lwt_condition.broadcast c ()) t.slot_freed;
      Hashtbl.iter (fun _ c -> Lwt_condition.broadcast c ()) t.wake;
      t.loops >>= fun () ->
      let running () = Hashtbl.fold (fun _ p acc -> p :: acc) t.running [] in
      (* Keep extending leases of in-flight jobs while waiting for them to
         finish, so another worker doesn't rescue them during shutdown. *)
      let beat = Float.min (t.lease /. 3.) 10. in
      let rec keep_alive () =
        if Hashtbl.length t.running = 0 then Lwt.return_unit
        else
          Lwt_unix.sleep beat >>= fun () ->
          if Hashtbl.length t.running = 0 then Lwt.return_unit
          else keep_leases t (Unix.gettimeofday ()) >>= keep_alive
      in
      let hb = keep_alive () in
      let all_done =
        Lwt.catch (fun () -> Lwt.join (running ())) (fun _ -> Lwt.return_unit)
      in
      let timer = Lwt_unix.sleep t.shutdown_timeout in
      Lwt.choose [ (all_done >|= fun () -> true); (timer >|= fun () -> false) ]
      >>= fun in_time ->
      Lwt.cancel timer;
      Lwt.cancel hb;
      (if in_time then Lwt.return_unit
       else (
         Log.warn (fun m ->
             m "%d jobs still running after %gs: cancelled and put back"
               (Hashtbl.length t.running) t.shutdown_timeout);
         List.iter Lwt.cancel (running ());
         t.db.use (fun (module C : CONN) -> C.collect_list Q.release t.id)
         >|= function
         | Ok _ -> ()
         | Error e ->
             (* They come back when their leases run out. *)
             warn_db "jobs couldn't be put back" e))
      >>= fun () ->
      (* Another worker leads at once, not when this one's term runs out. *)
      (if not t.leader then Lwt.return_unit
       else
         t.db.use (fun (module C : CONN) -> C.exec Q.resign t.id) >|= function
         | Ok () -> t.leader <- false
         | Error e -> warn_db "the leadership couldn't be handed on" e)
      >|= fun () -> Lwt.wakeup_later t.finisher ())
end

(* ---------- for tests ---------- *)

let drain ?queues db jobs =
  let registry = registry_of jobs in
  let queues = match queues with Some qs -> qs | None -> queues_of jobs in
  let worker = "drain-" ^ new_worker_id () in
  (* One at a time, so that jobs run in the order a queue gives them. *)
  let rec queue q n =
    let* taken = claim db ~worker ~lease:3600. q 1 in
    match taken with
    | [] -> Lwt.return_ok n
    | t :: _ ->
        let* () = Lwt_result.ok (run_one db ~worker registry t) in
        queue q (n + 1)
  in
  (* A job may enqueue another, in any queue: go round until nothing ran. *)
  let rec round total =
    let* n =
      List.fold_left
        (fun acc q ->
          let* n = acc in
          queue q n)
        (Lwt.return_ok 0) queues
    in
    if n = 0 then Lwt.return_ok total else round (total + n)
  in
  round 0

(* ---------- looking after the table ---------- *)

module Admin = struct
  type info = {
    id : int;
    kind : string;
    queue : string;
    state : string;
    attempt : int;
    max_attempts : int;
    last_error : string option;
    tags : string list;
  }

  let counts (module C : CONN) = C.collect_list Q.counts ()

  let list ?state ?queue ?kind ?tag ?(limit = 100) (module C : CONN) =
    C.collect_list Q.list ((state, queue, kind, tag), limit)
    |> Lwt_result.map
         (List.map
            (fun
              ( (id, kind, queue),
                ((state, attempt, max_attempts), last_error, tags) )
            ->
              {
                id;
                kind;
                queue;
                state;
                attempt;
                max_attempts;
                last_error;
                tags = split_tags tags;
              }))

  let cancel (module C : CONN) id =
    let* ids = C.collect_list Q.cancel id in
    if ids <> [] then Lwt.return_ok true
    else
      let* ids = C.collect_list Q.cancel_running id in
      Lwt.return_ok (ids <> [])

  let pause (module C : CONN) queue = C.exec Q.pause queue

  let resume (module C : CONN) queue =
    C.find Q.resume queue |> Lwt_result.map ignore

  type queue = { name : string; paused_at : float option }
  type leader = { worker : string; elected_at : float; expires_at : float }

  let leader_q =
    Caqti_request.Infix.(Caqti_type.(unit ->? t3 string float float))
      "SELECT leader, extract(epoch FROM elected_at)::float8, extract(epoch \
       FROM expires_at)::float8 FROM errand_leader WHERE name = 'default' AND \
       expires_at > now()"

  let leader (module C : CONN) =
    C.find_opt leader_q ()
    |> Lwt_result.map
         (Option.map (fun (worker, elected_at, expires_at) ->
              { worker; elected_at; expires_at }))

  let queues (module C : CONN) =
    C.collect_list Q.queues ()
    |> Lwt_result.map (List.map (fun (name, paused_at) -> { name; paused_at }))

  let retry (module C : CONN) id =
    C.collect_list Q.retry_now id |> Lwt_result.map (fun ids -> ids <> [])

  type detail = {
    info : info;
    args : string;
    priority : int;
    run_at : float;
    created_at : float;
    finished_at : float option;
    locked_by : string option;
    locked_until : float option;
    unique_key : string option;
    errors : failure list;
    workflow : (string * string) option;
    deps : string list;
    blocked_by : string option;
    metadata : (string * Yojson.Safe.t) list;
    cancel_requested_at : float option;
  }

  and failure = { at : float option; attempt : int; error : string }

  module Get = struct
    open Caqti_request.Infix
    open Caqti_type

    let epoch col = Printf.sprintf "extract(epoch FROM %s)::float8" col

    (* [errors] is filled in by its own statement, below. *)
    let detail =
      product
        (fun
          id
          kind
          queue
          state
          attempt
          max_attempts
          last_error
          args
          priority
          run_at
          created_at
          finished_at
          locked_by
          locked_until
          unique_key
          workflow_id
          task
          deps
          blocked_by
          tags
          metadata
          cancel_requested_at
        ->
          {
            info =
              {
                id;
                kind;
                queue;
                state;
                attempt;
                max_attempts;
                last_error;
                tags = split_tags tags;
              };
            args;
            priority;
            run_at;
            created_at;
            finished_at;
            locked_by;
            locked_until;
            unique_key;
            errors = [];
            workflow =
              (match (workflow_id, task) with
              | Some w, Some t -> Some (w, t)
              | _ -> None);
            deps = (if deps = "" then [] else String.split_on_char '\031' deps);
            blocked_by;
            metadata = metadata_of_text metadata;
            cancel_requested_at;
          })
      @@ proj int (fun d -> d.info.id)
      @@ proj string (fun d -> d.info.kind)
      @@ proj string (fun d -> d.info.queue)
      @@ proj string (fun d -> d.info.state)
      @@ proj int (fun d -> d.info.attempt)
      @@ proj int (fun d -> d.info.max_attempts)
      @@ proj (option string) (fun d -> d.info.last_error)
      @@ proj string (fun d -> d.args)
      @@ proj int (fun d -> d.priority)
      @@ proj float (fun d -> d.run_at)
      @@ proj float (fun d -> d.created_at)
      @@ proj (option float) (fun d -> d.finished_at)
      @@ proj (option string) (fun d -> d.locked_by)
      @@ proj (option float) (fun d -> d.locked_until)
      @@ proj (option string) (fun d -> d.unique_key)
      @@ proj (option string) (fun d -> Option.map fst d.workflow)
      @@ proj (option string) (fun d -> Option.map snd d.workflow)
      @@ proj string (fun d -> String.concat "\031" d.deps)
      @@ proj (option string) (fun d -> d.blocked_by)
      @@ proj string (fun d -> String.concat "\031" d.info.tags)
      @@ proj string (fun d -> metadata_text d.metadata)
      @@ proj (option float) (fun d -> d.cancel_requested_at)
      @@ proj_end

    let job =
      (int ->? detail)
        (Printf.sprintf
           "SELECT id, kind, queue, state, attempt, max_attempts, last_error, \
            args, priority, %s, %s, %s, locked_by, %s, unique_key, \
            workflow_id, task, array_to_string(deps, chr(31)), blocked_by, \
            array_to_string(tags, chr(31)), metadata::text, %s FROM \
            errand_jobs WHERE id = ?"
           (epoch "run_at") (epoch "created_at") (epoch "finished_at")
           (epoch "locked_until")
           (epoch "cancel_requested_at"))

    let errors =
      (int ->* t3 (option float) int string)
        "SELECT (e->>'at')::float8, coalesce((e->>'attempt')::int, 0), \
         coalesce(e->>'error', e::text) FROM errand_jobs, \
         jsonb_array_elements(errors) WITH ORDINALITY AS u(e, n) WHERE id = ? \
         ORDER BY n"
  end

  let get (module C : CONN) id =
    let* job = C.find_opt Get.job id in
    match job with
    | None -> Lwt.return_ok None
    | Some d ->
        let* errors = C.collect_list Get.errors id in
        let errors =
          List.map (fun (at, attempt, error) -> { at; attempt; error }) errors
        in
        Lwt.return_ok (Some { d with errors })
end

(* ---------- for tests ---------- *)

module Testing = struct
  module Q = struct
    open Caqti_request.Infix
    open Caqti_type

    let enqueued =
      (t3 string (option string) (option string) ->* t2 int string)
        "SELECT id, args FROM errand_jobs WHERE kind = $1 AND ($2::text IS \
         NULL OR state = $2) AND ($3::text IS NULL OR queue = $3) ORDER BY id"
  end

  let enqueued_jobs ?state ?queue (module C : CONN) (kind : _ kind) =
    let* rows = C.collect_list Q.enqueued (kind.name, state, queue) in
    Lwt.return_ok
      (List.map
         (fun (id, args) ->
           match kind.decode args with
           | Ok a -> (id, a)
           | Error m ->
               failwith
                 (Printf.sprintf "Errand.Testing: %s #%d can't be read: %s"
                    kind.name id m))
         rows)

  let enqueued ?state ?queue c kind =
    enqueued_jobs ?state ?queue c kind |> Lwt_result.map (List.map snd)
end

module Private = struct
  let cron_matches text tm =
    Result.map (fun c -> Cron.matches c tm) (Cron.parse text)

  let default_backoff = default_backoff
  let enqueue_due = enqueue_due
end
