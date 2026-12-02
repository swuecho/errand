# errand

Background jobs for OCaml, on PostgreSQL.

A job is a row in a table. It is enqueued on your own database connection, so
in your own transaction: the job exists if and only if the work that asked for
it was committed. Any number of worker processes take jobs from the table and
run them, with retries, schedules and recovery from a worker that died.

It needs PostgreSQL, [Caqti](https://github.com/paurkedal/ocaml-caqti) and
[Lwt](https://github.com/ocsigen/lwt) — no separate broker or ppx. (It also uses
[postgresql-ocaml](https://github.com/mmottl/postgresql-ocaml) to listen for new
jobs, [yojson](https://github.com/ocaml-community/yojson) for metadata and
errors, and [ocaml-cel](https://github.com/swuecho/ocaml-cel) for workflow
conditions.)

```ocaml
(* What the job is: a name and how its argument is stored. *)
let welcome =
  Errand.kind "welcome" ~queue:"mail" ~encode:string_of_int
    ~decode:(fun s -> Option.to_result ~none:"not an id" (int_of_string_opt s))

(* Where the work is asked for: in the transaction that creates the user. *)
let register (module Db : Caqti_lwt.CONNECTION) email =
  Db.with_transaction (fun () ->
      let* user_id = Db.find insert_user email in
      let* _job = Errand.enqueue (module Db) welcome user_id in
      Lwt.return_ok user_id)

(* The process that does the work says what the work is. *)
let () =
  let db = { Errand.use = (fun f -> Caqti_lwt_unix.Pool.use f pool) } in
  let send = Errand.handle welcome (fun _ctx id -> Mailer.send_welcome id) in
  Lwt_main.run (Errand.Worker.run (Errand.Worker.create db [ send ]))
```

If the transaction rolls back, there is no job. If the process stops between
the commit and the email, the job is still in the table and a worker sends it.

`dune exec ./example/main.exe` runs a small program that does all of this; see
[example/main.ml](example/main.ml).

## Install

From this directory:

```sh
opam pin add errand . --kind=path
opam pin add errand-admin . --kind=path   # the web page, if you want it
opam pin add errand-cli . --kind=path     # the errand command, if you want it
```

errand evaluates workflow conditions with `cel`, from
[ocaml-cel](https://github.com/swuecho/ocaml-cel), which isn't in opam.
`errand.opam` brings it in with `pin-depends`, from that repository at a
fixed commit (see `errand.opam.template`), so the commands above install it
too. To take a newer cel, move the commit in the template.

## The tables

The tables (`errand_jobs`, and small ones for workflows, schedules, paused
queues and the leader) are in [sql/errand.sql](sql/errand.sql). Either copy
that file into your migrations, whatever runs them, or call
`Errand.install db` when the program starts. Every statement in it is safe
to run again. It also has the triggers that run [workflows](#workflows) and
wake workers. A table made by an earlier errand is brought up to date by
running the file again: its columns are added, and its errors, once plain
text, become JSON with no time.

## A kind of job, and what runs it

A kind is a name and a way to store the argument. It has no code to run in
it, so a program that only enqueues a job doesn't link what the job needs:

```ocaml
Errand.kind name ~encode ~decode
```

| Argument | Meaning | Default |
| --- | --- | --- |
| `name` | Stored with each job; finds its kind again when it runs. Keep it while jobs of this kind may be in the table. | |
| `~encode`, `~decode` | Store the argument as text, with whatever you use: a JSON library, a number, `Marshal`. | |
| `?queue` | Each queue has its own limit on jobs running at once. | `"default"` |
| `?max_attempts` | After this many failures the job is discarded. | 20 |
| `?timeout` | Seconds; a job that runs longer is cancelled and retried. | none |
| `?backoff` | Seconds to wait after the nth failure. | grows as n⁴ |
| `?tags` | Stored with each job: to find jobs by, and for [middleware](#middleware) to see. | none |
| `?unique` | What makes a job of this kind [unique](#unique-jobs). | not unique |

A worker is given a handler for each kind it runs:

```ocaml
Errand.handle kind (fun ctx arg -> ...)
```

`ctx` has the job's `id`, `kind`, `attempt`, `max_attempts`, `queue`,
`tags` and `metadata`. What the function returns decides what happens next:

| Result | The job is |
| --- | --- |
| `Ok ()` | completed |
| ``Error (`Retry message)``, or an exception | run again after its backoff, until `max_attempts`; then discarded |
| ``Error (`Discard message)`` | discarded now |
| ``Error (`Snooze seconds)`` | run again in that many seconds; not counted as an attempt |

A discarded job stays in the table with its errors, and runs no more until
someone retries it.

### At least once, or exactly once

**A job is run at least once.** If a worker dies while running one, another
runs it again. Write a job so that running it twice does no harm.

For a job whose work is in the database there is a stronger form:

```ocaml
Errand.handle_in_transaction kind (fun ctx db arg -> ...)
```

`db` is a connection in a transaction, and the job is marked done in that
same transaction. Its writes and the mark are committed together or not at
all, so the writes are never made twice. A failure, an exception or a timeout
rolls them back. What the function does outside that connection (an email,
another database) is not undone.

### Timeouts and cancelling

A timeout, a worker that is stopping, a lease that is lost and a person
cancelling the job all end it by cancelling its promise. A job waiting on
the network or a sleep ends there. One that is computing, or waiting on
something Lwt can't interrupt, can't be cancelled: it runs to its end, and
the worker waits for it rather than hand the job on while it is still
running.

`Errand.Admin.cancel db id` (or the admin page) cancels a waiting job at
once. A running one is asked to stop: its worker hears at once if it
[listens](#taking-new-jobs-at-once), at its next heartbeat (ten seconds or
so) if not, and cancels the job's promise. The job is then `cancelled`, not
retried, whatever it returns, unless it completes after all. In
`handle_in_transaction`, its transaction is rolled back. A worker that dies
meanwhile leaves it cancelled too, not run again.

## Enqueuing

```ocaml
Errand.enqueue db kind arg
```

It returns the job's id.

- `~delay:60.` runs it no sooner than in a minute.
- `~at:time` runs it no sooner than that time, in seconds since 1970 as
  `Unix.gettimeofday` gives them.
- `~priority:5` runs it before the queue's other due jobs; the default is 0.
- `~queue`, `~max_attempts`, `~tags` are this job's, instead of its kind's.
- `~metadata:[ ("trace_id", `String id) ]` is a JSON object kept with the
  job, for middleware and people to see.
- `~unique_key:"report-2026-11"` adds nothing, and returns `None`, while a job
  with that key is waiting or running. `~unique` is [more](#unique-jobs).

`Errand.enqueue_many db kind args` adds a job for each argument, a thousand to
a statement, and returns how many. It takes the same options, for each job.

### Unique jobs

A kind (or one `enqueue`) can say what makes its jobs unique. While a job
holds a key, another with the same key isn't added, and `enqueue` returns
`None`:

```ocaml
let report =
  Errand.kind "report" ~encode ~decode
    ~unique:(Errand.unique ~by_args:true ~period:3600. ())
```

| `Errand.unique` | Jobs are told apart by | |
| --- | --- | --- |
| `()` | their kind | one waiting or running at a time |
| `~by_args:true` | and their argument, as encoded | `encode` must give the same text for the same value |
| `~by_queue:true` | and their queue | |
| `~period:3600.` | and the hour they are due in | by this process's clock |
| ``~also:[ `Completed ]`` | | a job holds its key once completed too: at most one ever, until `~retention` deletes it |

A `~unique_key` given with it is one more part of the key. A `~unique_key`
alone is as it always was: that key, for every kind. `enqueue_many` leaves
out each job whose key is held, by a job in the table or one before it in
the list.

A key always holds while its job waits or runs, so a worker never moves a
job onto a key that is taken. Retrying a finished job whose key another job
holds by then fails, with a unique violation.

## Jobs that lead to other jobs

A job whose handler runs in a transaction can enqueue what comes next on
the connection it is given.
Then the next job is added in the same transaction that marks this one
done: both happen or neither does, whatever happens to the worker.

**A chain.** Each step enqueues the next:

```ocaml
let fetch =
  Errand.handle_in_transaction fetch_kind (fun _ctx db url ->
      let* page = download url in              (* outside the transaction *)
      let* () = save_page db url page in       (* inside it *)
      let* _ = Errand.enqueue db index_kind url in
      Lwt.return_ok ())
```

If `fetch` fails, is retried or is discarded, nothing was enqueued: `index`
runs once, after a `fetch` that finished. (Map Caqti's errors to
`` `Retry `` where the types need it.)

With `Errand.handle` instead, the next job is enqueued on a connection of
your own, outside the mark. A worker that dies between the two leaves the
step to run again, and enqueue the next one again. Give the next job a
`~unique_key` if that matters, or use `handle_in_transaction`.

**Fan-out.** A step enqueues many with `Errand.enqueue_many`, in the same
way.

**A join: one job once all of a group are done.** Keep how many are left in
a table of your own, and have each part count itself off in its transaction.
The part that brings it to zero enqueues the last job:

```sql
CREATE TABLE batches (id BIGINT PRIMARY KEY, remaining INT NOT NULL);
```

```ocaml
let part =
  Errand.handle_in_transaction part_kind (fun _ctx (module Db) p ->
      let* () = do_part (module Db) p in
      let* remaining = Db.find one_fewer p.batch in
      (* UPDATE batches SET remaining = remaining - 1
         WHERE id = $1 RETURNING remaining *)
      if remaining = 0 then
        let* _ = Errand.enqueue (module Db) summary_kind p.batch in
        Lwt.return_ok ()
      else Lwt.return_ok ())
```

The `UPDATE` locks the batch's row, so two parts finishing at once take
turns, and only one sees zero. Create the row and enqueue the parts in one
transaction, so that a part never finds its batch missing.

If a part is discarded, the count never reaches zero and the last job never
runs, and nothing says so. When the whole graph is known up front, a
workflow (next) does all of this for you, failures included. A chain is still
the way when a step decides what comes next.

## Workflows

A workflow is a set of tasks, each a job of some kind, each waiting for the
tasks it names. They are enqueued together, in one statement, and each runs
once the tasks it waits for are done:

```ocaml
let w = Errand.Workflow.create ~name:"Publish photo" () in
let fetch   = Errand.Workflow.add w "fetch" fetch_kind url in
let resize  = Errand.Workflow.add w "resize" ~after:[ fetch ] resize_kind url in
let scan    = Errand.Workflow.add w "scan" ~after:[ fetch ] scan_kind url in
let _publish = Errand.Workflow.add w "publish" ~after:[ resize; scan ] publish_kind url in
let* _ = Errand.Workflow.enqueue db w
```

`resize` and `scan` run at once after `fetch`, and `publish` after both.
Tasks are ordinary jobs otherwise: the same workers run them, with their
kind's queue, attempts and backoff, and nothing about the handlers changes.

| When a task it waits for is | A task |
| --- | --- |
| completed | is due once nothing it waits for is still to finish |
| discarded, cancelled, or deleted from the table | is cancelled, and so on down, each saying which task failed, unless it ignores that failure |
| retried (`Errand.Admin.retry`, or the admin page) | that was cancelled because of it waits again |

- A task that waits is `pending`. Cancelling it (`Errand.Admin.cancel`)
  cancels what waits for it.
- A task can only wait for tasks already in its workflow, so there are no
  cycles. Two tasks of one name raise `Invalid_argument`.
- `~id` gives the workflow's id (random by default), and enqueuing an id that
  is in the table already is refused, with nothing added. `~name` is for
  people, on the admin page.

### Going ahead after a failure

`~ignore:[ `Discarded; `Cancelled; `Deleted ]` on `create` is every task's;
on `add` it replaces the workflow's for that task, `~ignore:[]` included. A
task that ignores a failure counts that task as done:

```ocaml
let _audit = Errand.Workflow.add w "audit" ~after:[ send ] ~ignore:[ `Discarded ] audit_kind id
```

### Adding to a workflow that is running

`Errand.Workflow.extend db id` is the workflow as it is, to add tasks to;
`Errand.Workflow.find w name` is one of its tasks, to wait for. From a task's
own handler, `Errand.Workflow.of_job db ctx.id`: in `handle_in_transaction`,
the new tasks are added if and only if this task is done.

```ocaml
Errand.handle_in_transaction plan (fun ctx db day ->
    let* w = Errand.Workflow.of_job db ctx.id in
    let w = Option.get w in
    let me = Option.get (Errand.Workflow.find w "plan") in
    let shards =
      List.map (fun s -> Errand.Workflow.add w ("shard " ^ s) ~after:[ me ] shard s)
        (shards_for day)
    in
    let _ = Errand.Workflow.add w "merge" ~after:shards merge day in
    let* _ = Errand.Workflow.enqueue db w in
    Lwt.return_ok ())
```

A task added after one that is done is due at once; after one that failed,
it is cancelled at once.

### Passing results along

A task records a result, stored when the job is marked done, with it, for
the tasks after it to read. Define its type once, as a kind is defined,
where both handlers can see it:

```ocaml
type risk = { risk : int } [@@deriving yojson]

let score : risk Errand.Workflow.Output.t =
  Errand.Workflow.Output.yojson risk_to_yojson risk_of_yojson

(* the task "score" *)
Errand.handle score_kind (fun ctx order ->
    Errand.Workflow.Output.set ctx score { risk = 90 };
    Lwt.return_ok ())

(* a task after it *)
Errand.handle review_kind (fun ctx order ->
    let* r = Errand.Workflow.Output.get db ctx score "score" in
    ...)
```

`get` gives `None` if the task recorded nothing (or isn't one this task
waits for). Its errors are a handler's, for `let*`: the database failing is
a `` `Retry ``, an output that can't be decoded a `` `Discard ``. In
`handle_in_transaction`, `get_in` reads on the handler's connection.
Besides `yojson` there are `Output.json` (any JSON), `Output.string`, and
`Output.make ~encode ~decode` for any other encoding; but an output that is
JSON is one a [condition](#conditions) can look into.

Underneath, an output is text: `Errand.Workflow.set_output ctx text` and
`Errand.Workflow.output db ~job:ctx.id "fetch"` deal in it directly, and
`Errand.Workflow.deps ~recursive:true db ctx.id` gives every task before
this one, with their states and outputs.

### Conditions

A task can run only if a [CEL](https://github.com/google/cel-spec)
expression over the tasks it waits for is true:

```ocaml
let score = Errand.Workflow.add w "score" score_kind order in
let _ =
  Errand.Workflow.add w "review" ~after:[ score ]
    ~condition:{|deps.score.output.risk > 80|} review_kind order
in
let _ =
  Errand.Workflow.add w "ship" ~after:[ score ]
    ~condition:{|deps.score.output.risk <= 80|} ship_kind order
in
```

The worker that takes the task evaluates it first, with `deps`: each task
in `~after`, by name, as `{"state": ..., "output": ...}`. An output that is
JSON is read as JSON, so `deps.score.output.risk` reaches into
`{"risk": 42}`; any other output is a string, and none is `null`.

- `true`: the task runs.
- `false`: it is skipped, which is to say cancelled, with
  `skipped: its condition is false: ...` as its error. The tasks after it
  are cancelled too, unless they ignore `` `Cancelled `` — so a task that
  joins two branches, one of which is skipped, takes
  `~ignore:[ `Cancelled ]`, and can look at `deps.ship.state` itself.
- An error (a missing key, a value that isn't a bool): the task is
  discarded, with the error and where in the expression it was. What the
  condition sees won't change, so it isn't retried.

A condition that isn't valid CEL is refused by `Workflow.add`
(`Invalid_argument`). The expression is stored in the `condition` column
and shown on the admin page. Evaluation is in OCaml, in the worker, not in
SQL: any of CEL's functions and macros work (`startsWith`, `exists`,
`size`, `matches`, timestamps, ...).

### A whole workflow

| | |
| --- | --- |
| `Errand.Workflow.load db id` | it and every task: state, what it waits for, output, error |
| `Errand.Workflow.list db` | the newest, with how many tasks are in each state |
| `Errand.Workflow.cancel db id` | cancels its pending and available tasks; running ones finish |
| `Errand.Workflow.retry db id` | runs it again, once no task is still to finish |

`retry` takes `~mode`: `` `All `` (the default), `` `Failed `` (the discarded
and cancelled tasks), or `` `Failed_and_downstream `` (those and every task
after them, even completed ones). Their attempts start again; with
`~reset_history:true` their errors go too. Each retry counts one more run.

A workflow is deleted as a whole, by the worker's `~retention`, once every
task is completed or cancelled: never a task at a time, so a task never
finds one it waits for gone. One with a discarded task is kept, as discarded
jobs are.

### How it works

All of this is SQL in [sql/errand.sql](sql/errand.sql): a trigger on
`errand_jobs`, so it happens in the same transaction as the change of state,
whatever made it (a worker, the admin page, or SQL of your own), and
functions for adding and retrying. The tasks of one workflow take turns,
by a lock held to the end of the transaction, so that the last two tasks a
task waits for, finishing at the same moment, can't each miss the other.
That needs the default `READ COMMITTED` isolation: don't complete or add
tasks in a `REPEATABLE READ` or `SERIALIZABLE` transaction.

### Compared with River

This follows [River](https://riverqueue.com/docs/pro/workflows)'s workflows
(River Pro): dependencies, fan-out and fan-in, failures cancelling what
follows unless ignored, retrying a workflow by mode, adding tasks to a
running one, outputs, and retention by workflow. Conditions are CEL, as
River's are, but evaluated once, when what a task waits for is done: River
also has signals and timers that a waiting task can be woken by; errand
doesn't.

## Workers

```ocaml
let worker =
  Errand.Worker.create
    ~queues:[ ("mail", 5); ("default", 20) ]
    db
    [ Errand.handle welcome send_welcome; Errand.handle report build_report ]

let () =
  let stop _ = Lwt.async (fun () -> Errand.Worker.stop worker) in
  ignore (Lwt_unix.on_signal Sys.sigterm stop);
  Lwt_main.run (Errand.Worker.run worker)
```

- **Queues.** `~queues` gives each queue to take from and how many of its jobs
  may run at once in this process. By default: every queue the kinds name, ten
  jobs each.
- **Several processes.** Run as many workers as you like on one table. A job is
  taken by one of them (`FOR UPDATE SKIP LOCKED`).
- **A worker that dies.** A job is taken with a lease (`~lease`, 60 seconds)
  that its worker keeps extending. If the process dies, the lease runs out and
  another worker takes the job.
- **A worker that loses the database.** If it can't extend its leases for a
  whole lease, or finds a job has been given to another worker, it cancels
  the job on its side.
- **Stopping.** `stop` takes no more jobs and waits for the running ones
  (`~shutdown_timeout`, 30 seconds). Those still running then are cancelled
  and put back, to be run again.
- **Latency.** An idle queue is looked at every `~poll` seconds (1 by
  default), so a job waits up to that long. A busy queue is looked at again as
  soon as a job finishes. With `~listen` (below), a new job is taken at once.
- **Old jobs.** Completed jobs are deleted a week after they finish
  (`~retention`), cancelled ones after `~cancelled_retention` (the same by
  default). Discarded jobs are kept, to be looked at and retried, unless
  `~discarded_retention` is given.
- **One leader.** Of the workers on a database, one at a time frees the jobs
  of workers that died and deletes old jobs, so that a hundred workers don't
  all do it. Any worker can lead: it holds a row in `errand_leader` for half
  a minute at most, and keeps extending it. When it stops, another takes
  over: at once if it stopped with `stop`, within that half minute if it
  died. `Errand.Worker.is_leader` says which.
- **A kind the worker has no handler for** is left, as a failed job is, for a
  worker that has one, so two versions of a program can share a table during
  a deploy. If none ever does, the job is discarded once its attempts are
  used up, with an error that says so.

### Taking new jobs at once

```ocaml
Errand.Worker.create ~listen:(Sys.getenv "DATABASE_URL") db handlers
```

With `~listen`, a PostgreSQL connection string or URI, the worker keeps one
connection of its own (outside `db`, shown in `pg_stat_activity` as
`errand listener`) that `LISTEN`s on the channel `errand_jobs`. A trigger
announces each job that can run now: one enqueued without a delay, a retry
from the admin, a workflow task whose dependencies are done, a job put back
by a worker that stopped. The worker that hears it looks at that queue at
once instead of at its next poll. Notifications are sent at commit, so a job
enqueued in a transaction that rolls back is never announced; one
`enqueue_many` is one notification.

A notification is only a hint, and the worker keeps polling, because some
jobs are never announced and some notifications are missed:

- a job enqueued with `~delay` or `~at`, a retry after its backoff, a
  snoozed job and one whose worker died become due as time passes, with
  nothing to announce them;
- PostgreSQL keeps no notification for a connection that is down. When the
  listening connection fails, the worker logs it, connects again (after a
  second, then longer, up to 30), and looks at every queue once it is back.
  A connection that goes quiet without closing is found by a query every
  30 seconds or so.

So `~poll` can stay as it is; nothing is lost without `~listen`, only
slower. Leave it out behind a pooler that doesn't keep a session (PgBouncer
in transaction mode), or point it past the pooler at the database.

`db` is how a worker gets a connection:

```ocaml
let db = { Errand.use = (fun f -> Caqti_lwt_unix.Pool.use f pool) }
```

### Middleware

Code run around every job a worker runs, for timing, tracing, or logging
with the job's tags and metadata:

```ocaml
let timed : Errand.middleware = fun ctx run ->
  let t0 = Unix.gettimeofday () in
  let+ result = run () in
  Metrics.observe ctx.kind (Unix.gettimeofday () -. t0);
  result

Errand.Worker.create ~middleware:[ traced; timed ] db handlers
```

The first is outermost. What a middleware returns is what the job is taken
to have returned, so it can turn a result into another. It runs within the
kind's timeout, and in `handle_in_transaction`'s transaction.

### Events

`Errand.Worker.subscribe worker f` calls `f` with each job the worker runs,
once what became of it is recorded: `` `Completed ``,
``  `Retried error ``, `` `Discarded error ``, `` `Snoozed seconds ``,
`` `Cancelled reason ``, `` `Lost `` (another worker had it) or
`` `Stopped `` (the worker stopped), with the job's `ctx` and how long it
took. `Errand.Worker.unsubscribe` stops it.

## Recurring jobs

```ocaml
Errand.Worker.create db handlers
  ~periodic:[ Errand.periodic ~name:"nightly" ~cron:"0 3 * * *" report () ]
```

The schedule is the usual five fields, `minute hour day month weekday`, in
UTC, by the database's clock. However many workers have the same schedule,
each time is enqueued once. A time that passes while no worker is running is
not made up for.

## Testing

`Errand.drain db handlers` runs every job that is due, one after another, and
returns how many it ran. A test enqueues, drains, and looks at what the jobs
did, with no worker and no waiting:

```ocaml
let* _ = Errand.enqueue c welcome 42 in
let* ran = Errand.drain db [ Errand.handle welcome send_welcome ] in
assert (ran = 1 && Mailer.sent () = [ 42 ])
```

A test of the code that enqueues, rather than the job, can check what is in
the table instead: `Errand.Testing.enqueued c kind` is the arguments of the
jobs of that kind, oldest first (`~state` and `~queue` to narrow it), and
`enqueued_jobs` the same with their ids.

```ocaml
let* () = register c "ada@example.com" in
let* sent = Errand.Testing.enqueued c welcome in
assert (sent = [ ada_id ])
```

## Looking after the table

`Errand.Admin` has:

| | |
| --- | --- |
| `counts` | jobs by queue and state |
| `list` | the newest, by `~state`, `~queue`, `~kind` or `~tag` |
| `get` | one job: its argument, metadata, and every error with when and at which attempt |
| `cancel`, `retry` | one job; a running job is asked to stop (see [above](#timeouts-and-cancelling)) |
| `pause`, `resume`, `queues` | a paused queue is taken from by no worker until it is resumed; running jobs go on, and jobs are still enqueued |

The table is plain SQL too:

```sql
SELECT kind, attempt, last_error FROM errand_jobs WHERE state = 'discarded';
```

### From the command line: errand-cli

The `errand-cli` package, in [cli/](cli/), is the `errand` program: the
same as the page, in a terminal or a script. It works on the database given
by `--database-url`, or `DATABASE_URL`:

```sh
errand status                         # jobs by queue and state, paused queues, the leader
errand list --state discarded         # the newest jobs: --queue, --kind, --tag, --limit
errand show 42                        # one job: argument, metadata, every error
errand cancel 42 43                   # a running job is asked to stop
errand retry 42
errand pause mail                     # no worker takes from it until...
errand resume mail
errand workflow list                  # and show ID, cancel ID, retry ID --mode failed
errand install                        # make the tables, or bring them up to date
errand schema > migrations/001_errand.sql
```

`status`, `list`, `show` and `workflow list|show` take `--json`. It exits 0
when all went well, 1 when something asked for couldn't be done (a job that
had finished, a workflow still running, one that isn't there) and 3 when the
database failed. `errand --help`, and `--help` after any command, say more.

### A web page: errand-admin

The `errand-admin` package, in [admin/](admin/), is a page on
[Dream](https://aantron.github.io/dream/) that shows jobs by queue and state,
lists the newest, shows one job with its argument, tags, metadata and every
error, and cancels (even while it runs) or retries one. It pauses and
resumes queues. It lists workflows too, and shows each with its tasks in the
order they can run, to cancel or retry. It updates itself every few seconds. It is a separate package
so that `errand` itself doesn't depend on a web framework.

The page is [Preact](https://preactjs.com/) written with
[htm](https://github.com/developit/htm), in [admin/app.js](admin/app.js): no
build step, and no CDN, since Preact and htm are in
[admin/vendor/](admin/vendor/) and built into the library. The OCaml side
serves that page and a small JSON API over `Errand.Admin`.

Mount it in your own Dream app, behind your own login and a session
middleware (cancelling and retrying check Dream's CSRF token):

```ocaml
Dream.router
  [ Dream.scope "/" [ require_admin ]
      [ Errand_admin.routes ~prefix:"/admin/jobs" db ] ]
```

Or run it on its own. It has no login, so it listens on 127.0.0.1 unless
`ERRAND_ADMIN_INTERFACE` says otherwise; `PORT` is 8080 by default:

```sh
DATABASE_URL=postgresql://... dune exec errand-admin
```

Workers log on the `Errand.src` source: a debug line for each job run, a
warning for a failure or a database that can't be reached.

## What it doesn't do

- Workflow signals or timers, as River has, nor conditions that wait on
  them. See [Workflows](#workflows).
- Rate limits, or limits on jobs running at once across processes (a
  queue's limit is for each worker).
- Middleware around enqueuing: only around running. Wrap `enqueue` in a
  function of your own for that.
- Tags, metadata, a queue or uniqueness for one task of a workflow: its
  kind's queue and attempts are used, with no tags.
- Any database but PostgreSQL, or any concurrency library but Lwt.

## Develop

```sh
dune build
dune test                 # schedules and backoff
scripts/test-pg.sh        # everything, on a throwaway Postgres in Docker
```

The database tests run whenever `ERRAND_TEST_PG_URL` is set, so they can also
be pointed at a database you already have. They drop and create the two
`errand_` tables.
