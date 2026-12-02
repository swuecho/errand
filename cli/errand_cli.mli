(** errand's tables from the command line: the [errand] program.

    {v
    errand status                     jobs by queue and state, the leader
    errand list --state discarded     the newest jobs
    errand show 42                    one job, with its errors
    errand cancel 42 43               cancel jobs (a running one is asked to stop)
    errand retry 42                   run a discarded or cancelled job again
    errand pause mail                 no worker takes from the queue
    errand resume mail
    errand workflow list|show|cancel|retry
    errand install                    make or update the tables
    errand schema                     print their SQL
    v}

    The database is [--database-url] or [DATABASE_URL]. *)

val main :
  ?out:Format.formatter ->
  ?err:Format.formatter ->
  ?argv:string array ->
  unit ->
  int
(** Runs the command [argv] ([Sys.argv] by default), printing to [out] and
    [err], and returns its exit code: 0, 1 if something asked for couldn't be
    done, 3 if the database failed, or cmdliner's for a command line it can't
    read. *)
