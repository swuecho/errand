(** Background jobs on PostgreSQL.

    A job is a row in a table. It is enqueued on your own connection, so in your
    own transaction: the job exists if and only if the work that asked for it
    was committed. Any number of worker processes take jobs from the table and
    run them, each job by one worker at a time.

    {[
    (* What the job is: a name and how its argument is stored. This is all
       the code that enqueues it needs. *)
    let welcome =
      Errand.kind "welcome" ~queue:"mail" ~encode:string_of_int
        ~decode:(fun s ->
          Option.to_result ~none:"not a user id" (int_of_string_opt s))

    (* Where the work is asked for, in the transaction that creates the user. *)
    let* _ = Errand.enqueue db welcome user.id in

    (* The process that does the work says what the work is. *)
    let worker =
      Errand.Worker.create pool
        [ Errand.handle welcome (fun _ctx id -> Mailer.send_welcome id) ]
    in
    Errand.Worker.run worker
    ]}

    A job is run {e at least} once: if a worker dies while running one, another
    runs it again. Write a job so that running it twice does no harm, or have it
    do its work in the transaction that marks it done
    ({!handle_in_transaction}).

    The tables are in {!schema}: copy [sql/errand.sql] into your migrations, or
    call {!install}. *)

(** {1 Jobs} *)

type error =
  [ `Retry of string  (** Run it again later; the message is recorded. *)
  | `Discard of string  (** Give up on it now, whatever attempts are left. *)
  | `Snooze of float
    (** Not yet: run it again in so many seconds. Doesn't count as an attempt.
    *) ]
(** How a job says it didn't finish. An exception is a [`Retry]. *)

type ctx = {
  id : int;
  kind : string;  (** The kind's name. *)
  attempt : int;  (** [1] the first time. *)
  max_attempts : int;
  queue : string;
  tags : string list;
  metadata : (string * Yojson.Safe.t) list;
}
(** The job being run. *)

type db = {
  use :
    'a.
    (Caqti_lwt.connection -> ('a, Caqti_error.t) result Lwt.t) ->
    ('a, Caqti_error.t) result Lwt.t;
}
(** How a worker gets a connection for as long as it needs one. With a Caqti
    pool: [{ use = (fun f -> Caqti_lwt_unix.Pool.use f pool) }]. *)

type 'a kind
(** A kind of job whose argument is an ['a]: what enqueues it and what runs it
    both refer to. It has no code to run in it, so a program that only enqueues
    a job doesn't link what the job needs. *)

type unique
(** What makes a job unique: see {!unique}. *)

val unique :
  ?by_args:bool ->
  ?by_queue:bool ->
  ?period:float ->
  ?also:[ `Completed | `Discarded | `Cancelled ] list ->
  unit ->
  unique
(** [unique ()]: while a job of a kind is waiting or running, another of that
    kind is not added: {!enqueue} returns [None].

    - [by_args]: only another with the same argument, as [encode] stores it (so
      [encode] must give the same text for the same value).
    - [by_queue]: only another in the same queue.
    - [period], in seconds: only another due in the same period (of those since
      1970, by this process's clock). [unique ~period:3600. ()] is at most one
      an hour.
    - [also]: states, besides waiting and running, in which a job keeps another
      out. [~also:[ `Completed ]] is at most one that ever completes (until it
      is deleted by the worker's [retention]).

    A [unique_key] given to {!enqueue} with it is one more thing to tell jobs
    apart by. Retrying a job ({!Admin.retry}) whose key another job holds by
    then fails, with a unique violation. *)

val kind :
  ?queue:string ->
  ?max_attempts:int ->
  ?timeout:float ->
  ?backoff:(int -> float) ->
  ?tags:string list ->
  ?unique:unique ->
  encode:('a -> string) ->
  decode:(string -> ('a, string) result) ->
  string ->
  'a kind
(** [kind name ~encode ~decode] is a kind of job.

    - [name] is stored with each job and finds its kind again when it is run:
      keep it for as long as jobs of this kind may be in the table.
    - [encode] and [decode] store the argument as text, with whatever you use
      for that (a JSON library, [Marshal], a number). A job whose argument can't
      be decoded is discarded.
    - [queue] is ["default"]. Each queue has its own limit on how many jobs run
      at once (see {!Worker.create}).
    - [max_attempts] is 20. A job that fails that many times is discarded: it
      stays in the table, with its errors, and runs no more.
    - [timeout], in seconds: a job that runs longer is cancelled and retried.
      None by default. See {!handle} for a job that can't be cancelled.
    - [backoff attempt] is how many seconds to wait after the [attempt]th
      failure. By default it grows steeply ([attempt]{^ 4} seconds, and a little
      more at random): 16 seconds after the first, a quarter of an hour after
      the fifth, 44 hours after the twentieth.
    - [tags]: stored with each job, to find jobs by ({!Admin.list}) and for
      middleware to see. None by default.
    - [unique]: what makes a job of this kind unique (see {!unique}). Not unique
      by default. *)

type handler
(** What a worker does for one kind of job. *)

val handle : 'a kind -> (ctx -> 'a -> (unit, error) result Lwt.t) -> handler
(** [handle kind run] runs jobs of [kind] with [run].

    A timeout, a worker that is stopping and a lease that is lost all end a job
    by cancelling its promise ([Lwt.cancel]). A job waiting on the network or a
    sleep ends there. One that is computing, or waiting on something Lwt can't
    interrupt, can't be cancelled: it runs to its end, and the worker waits for
    it rather than have it run twice at once. *)

val handle_in_transaction :
  'a kind ->
  (ctx -> Caqti_lwt.connection -> 'a -> (unit, error) result Lwt.t) ->
  handler
(** As {!handle}, for a job whose work is in the database: [run] is given a
    connection in a transaction, and the job is marked done in that transaction.
    Either its writes and the mark are both committed, or neither is: the writes
    are not made twice, whatever happens to the worker.

    Any other outcome ([`Retry], an exception, a timeout) rolls the transaction
    back. So does finding, at the end, that the job has been given to another
    worker. What [run] does outside the connection it is given (an email,
    another database) is not undone.

    This is also how one job leads to another: {!enqueue} the next job on the
    connection [run] is given, and it is added if and only if this one is marked
    done. A join (one job once all of a group are done) is a counter in a table
    of your own that each part takes one off in its transaction; the part that
    brings it to zero enqueues the last job. The README has both. *)

(** {1 Enqueuing} *)

val enqueue :
  ?at:float ->
  ?delay:float ->
  ?priority:int ->
  ?queue:string ->
  ?max_attempts:int ->
  ?tags:string list ->
  ?metadata:(string * Yojson.Safe.t) list ->
  ?unique:unique ->
  ?unique_key:string ->
  Caqti_lwt.connection ->
  'a kind ->
  'a ->
  (int option, [> Caqti_error.call_or_retrieve ]) result Lwt.t
(** [enqueue db kind arg] adds a job and returns its id. On a connection that is
    in a transaction, the job is added when the transaction commits, and not at
    all if it rolls back.

    - [at]: run it no sooner than this time, in seconds since 1970 as
      [Unix.gettimeofday] gives them.
    - [delay]: run it no sooner than in so many seconds. Giving both raises
      [Invalid_argument].
    - [priority]: of the jobs of a queue that are due, the one with the highest
      runs first. 0 by default.
    - [queue], [max_attempts], [tags]: this job's, instead of its kind's.
    - [metadata]: a JSON object stored with the job, for middleware and people
      to see. Empty by default.
    - [unique]: this job's, instead of its kind's (see {!unique}). If another
      job holds its key, nothing is added and the result is [None].
    - [unique_key]: if a job with this key is waiting or running, nothing is
      added and the result is [None]. Once that job has finished, the key is
      free again. A key alone is one for every kind; with [unique], it is one
      more part of that. *)

val enqueue_many :
  ?at:float ->
  ?delay:float ->
  ?priority:int ->
  ?queue:string ->
  ?max_attempts:int ->
  ?tags:string list ->
  ?metadata:(string * Yojson.Safe.t) list ->
  ?unique:unique ->
  Caqti_lwt.connection ->
  'a kind ->
  'a list ->
  (int, [> Caqti_error.call_or_retrieve ]) result Lwt.t
(** Adds a job for each argument, a thousand to a statement, and returns how
    many. In a transaction they are all added or none is; outside one, a failure
    part-way leaves the ones already added. The options are {!enqueue}'s, for
    each job. A unique job whose key is held (by a job in the table, or one
    before it in the list) is left out, and not counted. *)

(** {1 Workflows}

    Jobs that wait for others. A workflow is a set of tasks, each a job of some
    kind, each waiting for the tasks it names: enqueued together, in one
    statement, and run as the tasks they wait for are done.

    {[
    let w = Errand.Workflow.create ~name:"photo" () in
    let fetch = Errand.Workflow.add w "fetch" fetch_kind url in
    let resize = Errand.Workflow.add w "resize" ~after:[ fetch ] resize_kind url in
    let scan = Errand.Workflow.add w "scan" ~after:[ fetch ] scan_kind url in
    let _publish =
      Errand.Workflow.add w "publish" ~after:[ resize; scan ] publish_kind url
    in
    let* _ = Errand.Workflow.enqueue db w in
    ]}

    [resize] and [scan] run, at once, after [fetch]; [publish] after both.

    - A task that waits is [pending]. When none of the tasks it waits for is
      still to finish, it is due, in the same transaction.
    - A task it waits for {e fails} if it is discarded, cancelled, or deleted
      (no longer in the table). Then the task is cancelled, and so on down,
      unless it {!ignore}s that kind of failure, in which case that task counts
      as done.
    - Retrying a task ({!Admin.retry}) brings back the tasks that were cancelled
      because of it: they wait again. {!retry} runs a whole workflow again.
    - A task waits only for tasks already in its workflow, so there are no
      cycles.
    - A workflow is deleted as a whole, once every task in it is completed or
      cancelled, the last of them longer ago than the worker's [retention]:
      never a task at a time. One with a discarded task is kept.

    This is done by a trigger on [errand_jobs], in {!schema}: it applies however
    a task's state changes, by a worker, {!Admin} or SQL of your own. Tasks are
    ordinary jobs otherwise: the same workers run them, with their kind's queue,
    attempts and backoff.

    The tasks of one workflow take turns in that trigger, by a lock held to the
    end of the transaction. A transaction at the [REPEATABLE READ] or
    [SERIALIZABLE] isolation level doesn't see what was committed while it
    waited, so don't complete or add tasks in one. *)

module Workflow : sig
  type t
  (** A workflow being put together: a new one ({!create}) or one in the table
      already ({!extend}). *)

  type task
  (** A task in it, for others to wait for. *)

  type ignore = [ `Discarded | `Cancelled | `Deleted ]
  (** Failures of the tasks it waits for that a task goes ahead after anyway. *)

  val create : ?id:string -> ?name:string -> ?ignore:ignore list -> unit -> t
  (** A new, empty workflow.

      - [id] is stored with each task and must not be another workflow's; by
        default it is made at random.
      - [name] is for people: the admin page shows it.
      - [ignore] is each task's, unless {!add} says otherwise. None by default.
  *)

  val id : t -> string

  val add :
    t ->
    ?after:task list ->
    ?ignore:ignore list ->
    ?condition:string ->
    ?priority:int ->
    string ->
    'a kind ->
    'a ->
    task
  (** [add w name kind arg] adds a task of [kind] with [arg], which runs once
      every task in [after] is done. [name] is the task's name in [w]. [ignore]
      replaces the workflow's.

      [condition] is a {{:https://github.com/google/cel-spec}CEL} expression,
      evaluated by the worker when the task is due: the task runs if it is
      [true], and is skipped if it is [false], which is to say cancelled, with
      the condition as the reason, so that the tasks after it are cancelled too
      unless they ignore [`Cancelled]. It sees [deps], a map from the name of
      each task in [after] to its [state] and [output]: an output that is JSON
      is read as JSON, any other is a string, and none is [null].

      {[
      Errand.Workflow.add w "review" ~after:[ score ]
        ~condition:{|deps.score.output.risk > 80|} review_kind order
      ]}

      A condition that fails to evaluate (a missing key, a value that isn't a
      bool) discards the task: what it sees won't change, so it isn't retried.

      Raises [Invalid_argument] if [w] has a task of that name already, one of
      [after] is a task of another workflow, or [condition] isn't valid CEL. *)

  val name : task -> string

  val find : t -> string -> task option
  (** A task of [w] by its name: one added, or one in the table already if [w]
      came from {!extend}. *)

  val enqueue :
    Caqti_lwt.connection ->
    t ->
    (int, [> Caqti_error.call_or_retrieve ]) result Lwt.t
  (** Adds the tasks added to [w] since it was made, in one statement, and
      returns how many. In a transaction, they are added when it commits.

      A new workflow whose id is in the table already is refused, and nothing is
      added. A task added to one in the table is due at once if what it waits
      for is done, and cancelled at once if some of that failed. *)

  val extend :
    ?ignore:ignore list ->
    Caqti_lwt.connection ->
    string ->
    (t option, [> Caqti_error.call_or_retrieve ]) result Lwt.t
  (** The workflow of this id, to add tasks to: its tasks are there for new ones
      to wait for ({!find}). [None] if there is none. *)

  val of_job :
    ?ignore:ignore list ->
    Caqti_lwt.connection ->
    int ->
    (t option, [> Caqti_error.call_or_retrieve ]) result Lwt.t
  (** As {!extend}, for the workflow a job is a task of: from a task's handler,
      [of_job db ctx.id]. In {!handle_in_transaction}, with the connection it is
      given, the new tasks are added if and only if this one is done. *)

  (** {2 What a task leaves for the tasks after it} *)

  val set_output : ctx -> string -> unit
  (** Records [output] for the job being run, to be stored when it is marked
      done, with it: a job that isn't done stores nothing. Encode it as you
      like, as a kind's argument is. *)

  val output :
    Caqti_lwt.connection ->
    job:int ->
    string ->
    (string option, [> Caqti_error.call_or_retrieve ]) result Lwt.t
  (** [output db ~job name] is the output of the task [name] that the job [job]
      waits for ([ctx.id], from a handler): [None] if it recorded none, or [job]
      doesn't wait for such a task. *)

  (** Typed outputs: what a task records and the tasks after it read, encoded
      and decoded the same way at both ends. Define one, as a kind is defined,
      where both handlers can see it:

      {[
        type risk = { risk : int } [@@deriving yojson]

        let score : risk Errand.Workflow.Output.t =
          Errand.Workflow.Output.yojson risk_to_yojson risk_of_yojson

        (* in the handler of the task "score" *)
        Errand.Workflow.Output.set ctx score { risk = 90 }

        (* in the handler of a task after it *)
        let* r = Errand.Workflow.Output.get db ctx score "score" in
      ]}

      Encoded as JSON, an output is also what a [~condition] sees: with the one
      above, [deps.score.output.risk > 80]. *)
  module Output : sig
    type 'o t

    val make :
      encode:('o -> string) -> decode:(string -> ('o, string) result) -> 'o t

    val string : string t
    (** The text as it is. *)

    val json : Yojson.Safe.t t
    (** Any JSON. *)

    val yojson :
      ('o -> Yojson.Safe.t) -> (Yojson.Safe.t -> ('o, string) result) -> 'o t
    (** JSON, by these two functions: those ppx_deriving_yojson makes fit. *)

    val set : ctx -> 'o t -> 'o -> unit
    (** {!set_output}, encoded. *)

    val get :
      db ->
      ctx ->
      'o t ->
      string ->
      ('o option, [> `Retry of string | `Discard of string ]) result Lwt.t
    (** [get db ctx t name] is the output of the task [name] that the job being
        run waits for, decoded: [None] if it recorded none, or the job doesn't
        wait for such a task. Its errors are a handler's: one from the database
        is a [`Retry], an output that can't be decoded a [`Discard] (it won't
        decode next time either). *)

    val get_in :
      Caqti_lwt.connection ->
      ctx ->
      'o t ->
      string ->
      ('o option, [> `Retry of string | `Discard of string ]) result Lwt.t
    (** As {!get}, on this connection: from {!handle_in_transaction}'s handler,
        rather than take a second connection from the pool while holding one. *)
  end

  (** {2 Looking at workflows} *)

  type task_info = {
    job : int;  (** The task's job id. *)
    task : string;
    kind : string;
    queue : string;
    state : string;
    attempt : int;
    max_attempts : int;
    deps : string list;  (** The tasks it waits for. *)
    ignore : string list;
        (** The failures of those it goes ahead after: [discarded], [cancelled],
            [deleted]. *)
    blocked_by : string option;
        (** The task whose failure cancelled it, if that is why. *)
    output : string option;
    condition : string option;  (** Its CEL condition, if any. *)
    last_error : string option;
    finished_at : float option;
  }

  type info = {
    id : string;
    name : string option;
    attempt : int;  (** 1, and one more for each {!retry}. *)
    created_at : float;
    tasks : task_info list;  (** In the order they were added. *)
  }

  val load :
    Caqti_lwt.connection ->
    string ->
    (info option, [> Caqti_error.call_or_retrieve ]) result Lwt.t

  val deps :
    ?recursive:bool ->
    Caqti_lwt.connection ->
    int ->
    (task_info list, [> Caqti_error.call_or_retrieve ]) result Lwt.t
  (** The tasks a job waits for; with [recursive], and what they wait for, and
      so on. *)

  type summary = {
    id : string;
    name : string option;
    attempt : int;
    created_at : float;
    counts : (string * int) list;  (** How many of its tasks in each state. *)
  }

  val list :
    ?limit:int ->
    Caqti_lwt.connection ->
    (summary list, [> Caqti_error.call_or_retrieve ]) result Lwt.t
  (** The newest workflows first; 50 by default. *)

  (** {2 Changing a whole workflow} *)

  val cancel :
    Caqti_lwt.connection ->
    string ->
    (int, [> Caqti_error.call_or_retrieve ]) result Lwt.t
  (** Cancels its tasks that are pending or available, and returns how many.
      Tasks running go on to their end; what waits for them is cancelled
      already. *)

  type retry_mode =
    [ `All  (** Every task. *)
    | `Failed  (** The discarded and cancelled tasks. *)
    | `Failed_and_downstream
      (** Those, and every task after them, completed or not. *) ]

  val retry :
    ?mode:retry_mode ->
    ?reset_history:bool ->
    Caqti_lwt.connection ->
    string ->
    ( [ `Retried of int | `Still_running | `No_such_workflow ],
      [> Caqti_error.call_or_retrieve ] )
    result
    Lwt.t
  (** Runs a workflow again, once none of its tasks is still to finish: the
      tasks [mode] picks ([`All] by default) wait again, with all their attempts
      and no output, and those whose dependencies are done are due. Its
      [attempt] goes up by one. [reset_history] also clears their errors.

      [`Still_running] if a task of it is pending, available or running: then
      nothing is changed. *)
end

(** {1 The tables} *)

val schema : string
(** [sql/errand.sql]: the [errand_jobs] and [errand_periodic] tables, their
    indexes, and the trigger that runs {!Workflow}s. Every statement is safe to
    run again, and running them on a table made before workflows brings it up to
    date. *)

val install :
  Caqti_lwt.connection -> (unit, [> Caqti_error.call_or_retrieve ]) result Lwt.t
(** Runs {!schema}. For a program that doesn't keep migrations; one that does
    should have the file among them. *)

(** {1 Running jobs} *)

type periodic
(** A job to enqueue on a schedule. *)

val periodic : name:string -> cron:string -> 'a kind -> 'a -> periodic
(** [periodic ~name ~cron kind arg] enqueues [kind] with [arg] at the times
    [cron] gives: the usual five fields, [minute hour day month weekday], in
    UTC. ["*/5 * * * *"] is every five minutes, ["0 3 * * 1"] is 03:00 on
    Mondays.

    The time is the database's, not the worker's own clock. However many workers
    have the same schedule, each time is enqueued once; [name] is what tells
    schedules apart. A time that passes while no worker is running is not made
    up for.

    Raises [Invalid_argument] if [cron] can't be read. *)

type middleware =
  ctx -> (unit -> (unit, error) result Lwt.t) -> (unit, error) result Lwt.t
(** Run around each job a worker runs: [m ctx run] calls [run ()] to run the
    job, and returns what the job is to be taken to have returned. For timing,
    tracing, logging with the job's [tags] and [metadata]:

    {[
    let timed ctx run =
      let t0 = Unix.gettimeofday () in
      let+ r = run () in
      Metrics.observe ctx.kind (Unix.gettimeofday () -. t0);
      r
    ]}

    It runs within the kind's timeout and, for {!handle_in_transaction}, within
    the transaction. An exception from it is a [`Retry], as from a job. *)

type event = {
  job : ctx;
  outcome :
    [ `Completed
    | `Retried of string  (** It failed, and will be run again. *)
    | `Discarded of string
    | `Snoozed of float
    | `Cancelled of string
      (** Asked for while it ran, or a workflow's task skipped. *)
    | `Lost  (** Another worker had taken it: nothing was recorded. *)
    | `Stopped
      (** Stopped as the worker stopped or lost the database; it is run again.
      *) ];
  duration : float;  (** Seconds. *)
}
(** What became of a job a worker ran: see {!Worker.subscribe}. *)

module Worker : sig
  type t

  val create :
    ?queues:(string * int) list ->
    ?periodic:periodic list ->
    ?poll:float ->
    ?listen:string ->
    ?middleware:middleware list ->
    ?lease:float ->
    ?shutdown_timeout:float ->
    ?retention:float ->
    ?cancelled_retention:float ->
    ?discarded_retention:float ->
    db ->
    handler list ->
    t
  (** A worker that runs the kinds of job it has a handler for. A job of another
      kind is left, as a failed job is, for a worker that has one; if none ever
      does, it is discarded once its attempts are used up.

      - [queues]: the queues to take jobs from, each with how many of its jobs
        may run at once in this process. By default, every queue the kinds name,
        ten jobs each.
      - [poll]: how often, in seconds, an idle queue is looked at. 1 by default.
        A queue that is busy is looked at again as soon as a job finishes.
      - [listen]: a PostgreSQL connection string or URI
        (["postgresql://user:pass@host/db"]). The worker keeps a connection of
        its own to it, outside [db], and LISTENs for jobs being enqueued, so a
        job that can run now is taken at once rather than at the next poll. It
        is only a hint: the worker polls as well, for jobs that become due with
        time and for any notification missed while that connection was down (it
        is made again, and every queue looked at, when it is back). Without it,
        the worker only polls. Leave it out behind a pooler that doesn't keep a
        session, such as PgBouncer in transaction mode: point it at the database
        itself, or poll.
      - [lease]: a job is taken for this many seconds, and the worker extends
        that for as long as it runs. If the process dies, the job is free again
        once the lease runs out. If the worker can't reach the database for a
        whole lease, it cancels the jobs it is running, since they are about to
        be given to another. 60 by default.
      - [shutdown_timeout]: how long {!stop} waits for running jobs. 30 by
        default.
      - [middleware]: run around each job, the first outermost (see
        {!middleware}). None by default.
      - [retention]: completed jobs that finished longer ago than this many
        seconds are deleted. A week by default.
      - [cancelled_retention]: the same for cancelled jobs; [retention] by
        default.
      - [discarded_retention]: the same for discarded jobs. By default they are
        kept, to be looked at and retried.

      Of the workers on one database, one at a time leads: it frees the jobs of
      workers that stopped answering and deletes old jobs. Another takes over
      within half a minute or so of the leader stopping, at once if it stopped
      with {!stop}. *)

  val run : t -> unit Lwt.t
  (** Takes and runs jobs until {!stop}. A database that can't be reached is
      logged and tried again. *)

  val stop : t -> unit Lwt.t
  (** Takes no more jobs, and waits for those running. After [shutdown_timeout]
      the ones still running are cancelled and put back, to be run again.
      Resolves when {!run} has. *)

  type subscription

  val subscribe : t -> (event -> unit) -> subscription
  (** [subscribe worker f] calls [f] with each job this worker runs, once what
      became of it is recorded, until {!unsubscribe}. An exception from [f] is
      logged. *)

  val unsubscribe : subscription -> unit

  val is_leader : t -> bool
  (** Whether this worker leads, as of its last look (every ten seconds or so).
  *)
end

val drain :
  ?queues:string list -> db -> handler list -> (int, Caqti_error.t) result Lwt.t
(** Runs every job that is due, one after another, until none is, and returns
    how many were run. For tests: enqueue, [drain], then look at what the jobs
    did. A job that fails is due again after its [backoff]: with a [backoff] of
    0, [drain] runs it until it is done or discarded. *)

(** {1 Looking after the table} *)

module Admin : sig
  type info = {
    id : int;
    kind : string;
    queue : string;
    state : string;
        (** [pending] (a workflow's task, waiting for others), [available],
            [running], [completed], [discarded] or [cancelled]. *)
    attempt : int;
    max_attempts : int;
    last_error : string option;
    tags : string list;
  }

  val counts :
    Caqti_lwt.connection ->
    ((string * string * int) list, [> Caqti_error.call_or_retrieve ]) result
    Lwt.t
  (** How many jobs there are of each [(queue, state)]. *)

  val list :
    ?state:string ->
    ?queue:string ->
    ?kind:string ->
    ?tag:string ->
    ?limit:int ->
    Caqti_lwt.connection ->
    (info list, [> Caqti_error.call_or_retrieve ]) result Lwt.t
  (** The newest jobs first; 100 by default. Only those in [state], [queue], of
      [kind], with [tag], if given. *)

  val cancel :
    Caqti_lwt.connection ->
    int ->
    (bool, [> Caqti_error.call_or_retrieve ]) result Lwt.t
  (** Cancels a job that is waiting, [available] or [pending], at once.

      A job that is running is asked to stop: its worker cancels its promise as
      soon as it hears (at once, if it listens, see {!Worker.create}; otherwise
      within ten seconds or so), and the job is [cancelled] rather than retried,
      whatever it then returns, unless it completes. Until then it is still
      [running], with {!detail.cancel_requested_at} set.

      [false] if the job has finished or doesn't exist. Cancelling a workflow's
      task cancels the tasks that wait for it. *)

  val pause :
    Caqti_lwt.connection ->
    string ->
    (unit, [> Caqti_error.call_or_retrieve ]) result Lwt.t
  (** No worker takes a job from this queue until it is resumed. Jobs running go
      on, and jobs are still enqueued. A queue that has no jobs yet can be
      paused. *)

  val resume :
    Caqti_lwt.connection ->
    string ->
    (unit, [> Caqti_error.call_or_retrieve ]) result Lwt.t
  (** Workers take from the queue again: those that listen, at once. *)

  type queue = {
    name : string;
    paused_at : float option;  (** Since when, if it is paused. *)
  }

  val queues :
    Caqti_lwt.connection ->
    (queue list, [> Caqti_error.call_or_retrieve ]) result Lwt.t
  (** Every queue that has jobs or has been paused, by name. *)

  type leader = {
    worker : string;  (** The worker's id, its process id first. *)
    elected_at : float;
    expires_at : float;  (** Unless it extends it, as it does every beat. *)
  }

  val leader :
    Caqti_lwt.connection ->
    (leader option, [> Caqti_error.call_or_retrieve ]) result Lwt.t
  (** The worker that leads ({!Worker.create}), if one does. *)

  val retry :
    Caqti_lwt.connection ->
    int ->
    (bool, [> Caqti_error.call_or_retrieve ]) result Lwt.t
  (** Makes a discarded or cancelled job due now, with all its attempts again.
      [false] if it is neither. A workflow's task whose tasks it waits for
      aren't all completed is made [pending] instead, and the tasks that were
      cancelled because of it wait again. *)

  type detail = {
    info : info;
    args : string;  (** As [encode] stored it. *)
    priority : int;
    run_at : float;
        (** When it is due, or was last taken, in seconds since 1970. *)
    created_at : float;
    finished_at : float option;
    locked_by : string option;  (** The worker that has it, while running. *)
    locked_until : float option;  (** When that worker's lease runs out. *)
    unique_key : string option;
    errors : failure list;  (** Every failure, the first first. *)
    workflow : (string * string) option;
        (** Its workflow's id and its name there, if it is a task of one. *)
    deps : string list;  (** The tasks of its workflow it waits for. *)
    blocked_by : string option;
        (** The task whose failure cancelled it, if that is why. *)
    metadata : (string * Yojson.Safe.t) list;
    cancel_requested_at : float option;
        (** When its cancelling was asked for, while it ran. *)
  }

  and failure = {
    at : float option;
        (** When, in seconds since 1970; [None] for one recorded before errand
            kept the time. *)
    attempt : int;
    error : string;
  }

  val get :
    Caqti_lwt.connection ->
    int ->
    (detail option, [> Caqti_error.call_or_retrieve ]) result Lwt.t
  (** Everything about one job; [None] if there is no such job. *)
end

(** {1 Testing} *)

module Testing : sig
  val enqueued :
    ?state:string ->
    ?queue:string ->
    Caqti_lwt.connection ->
    'a kind ->
    ('a list, [> Caqti_error.call_or_retrieve ]) result Lwt.t
  (** The arguments of the jobs of [kind] in the table, oldest first: in [state]
      and [queue], if given. For a test that checks what was enqueued without
      running it:

      {[
      let* () = register c "ada@example.com" in
      let* sent = Errand.Testing.enqueued c welcome in
      assert (sent = [ ada_id ])
      ]}

      Raises [Failure] for one that [decode] can't read. *)

  val enqueued_jobs :
    ?state:string ->
    ?queue:string ->
    Caqti_lwt.connection ->
    'a kind ->
    ((int * 'a) list, [> Caqti_error.call_or_retrieve ]) result Lwt.t
  (** The same, with each job's id, for {!Admin.get}. *)
end

val src : Logs.src
(** What workers log: a debug line for each job run, a warning for a job that
    fails or a database that can't be reached. *)

(**/**)

(* For this library's tests. *)
module Private : sig
  val cron_matches : string -> Unix.tm -> (bool, string) result
  val default_backoff : int -> float

  val enqueue_due : db -> periodic list -> float -> unit Lwt.t
  (** Enqueues the schedules due in the minute the given time is in. *)
end
