(** A web page for the [errand_jobs] table, on Dream.

    It shows how many jobs there are of each queue and state, lists the newest
    jobs, shows one job in full, and cancels or retries one, updating itself
    every few seconds. It reads and writes the table only through
    {!Errand.Admin}.

    The page is Preact, written with htm, in [admin/app.js]: no build step, and
    Preact and htm are built into the library rather than loaded from a CDN. The
    server side is an HTML shell, those files, and a JSON API under
    [prefix/api].

    {[
    let db = { Errand.use = (fun f -> Caqti_lwt_unix.Pool.use f pool) } in
    Dream.run @@ Dream.logger @@ Dream.memory_sessions
    @@ Dream.router
         [
           Dream.scope "/" [ require_admin ]
             [ Errand_admin.routes ~prefix:"/admin/jobs" db ];
         ]
    ]}

    The page has no login of its own: put it behind yours, as [require_admin] is
    above. Cancelling and retrying check Dream's CSRF token, so they need a
    session middleware ([Dream.memory_sessions], [Dream.cookie_sessions] or
    [Dream.sql_sessions]) somewhere above them. *)

val routes : ?prefix:string -> Errand.db -> Dream.route
(** The page at [prefix], and its files and API under it. [prefix] is ["/"] by
    default; its links are absolute, so give the path it is mounted at in full.
*)
