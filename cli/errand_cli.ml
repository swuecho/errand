(* errand: errand's tables from the command line. See errand_cli.mli. *)

open Cmdliner

let ( let* ) = Lwt.bind

(* ---------- output ---------- *)

(* "2026-11-22 04:03:34", UTC. *)
let stamp t =
  let tm = Unix.gmtime t in
  Printf.sprintf "%04d-%02d-%02d %02d:%02d:%02d" (tm.tm_year + 1900)
    (tm.tm_mon + 1) tm.tm_mday tm.tm_hour tm.tm_min tm.tm_sec

(* "3m ago", "in 40s". *)
let relative ~now t =
  let d = Float.abs (now -. t) in
  let span =
    if d < 60. then Printf.sprintf "%.0fs" d
    else if d < 3600. then Printf.sprintf "%.0fm" (d /. 60.)
    else if d < 86400. then Printf.sprintf "%.1fh" (d /. 3600.)
    else Printf.sprintf "%.1fd" (d /. 86400.)
  in
  if t > now then "in " ^ span else span ^ " ago"

let when_ ~now = function
  | None -> "-"
  | Some t -> Printf.sprintf "%s UTC (%s)" (stamp t) (relative ~now t)

(* Columns padded to their widest cell; the last isn't padded. A cell's width
   is its length in bytes, which is right for what is shown here. *)
let table out headers rows =
  let widths =
    List.fold_left
      (fun ws row -> List.map2 (fun w c -> max w (String.length c)) ws row)
      (List.map String.length headers)
      rows
  in
  let line cells =
    let padded =
      List.map2 (fun w c -> Printf.sprintf "%-*s" w c) widths cells
      |> String.concat "  "
    in
    (* Without the spaces an empty last column would leave. *)
    let n = ref (String.length padded) in
    while !n > 0 && padded.[!n - 1] = ' ' do
      decr n
    done;
    Format.fprintf out "%s@\n" (String.sub padded 0 !n)
  in
  line headers;
  List.iter line rows

let one_line s =
  let s = String.map (function '\n' | '\r' | '\t' -> ' ' | c -> c) s in
  if String.length s > 60 then String.sub s 0 57 ^ "..." else s

let opt f = function None -> `Null | Some x -> f x
let str s = `String s

let print_json out json =
  Format.fprintf out "%s@\n" (Yojson.Safe.pretty_to_string json)

let info_fields (j : Errand.Admin.info) =
  [
    ("id", `Int j.id);
    ("kind", `String j.kind);
    ("queue", `String j.queue);
    ("state", `String j.state);
    ("attempt", `Int j.attempt);
    ("max_attempts", `Int j.max_attempts);
    ("last_error", opt str j.last_error);
    ("tags", `List (List.map str j.tags));
  ]

let info_json j : Yojson.Safe.t = `Assoc (info_fields j)

let detail_json (d : Errand.Admin.detail) : Yojson.Safe.t =
  `Assoc
    (info_fields d.info
    @ [
        ("args", `String d.args);
        ("priority", `Int d.priority);
        ("run_at", `Float d.run_at);
        ("created_at", `Float d.created_at);
        ("finished_at", opt (fun f -> `Float f) d.finished_at);
        ("locked_by", opt str d.locked_by);
        ("locked_until", opt (fun f -> `Float f) d.locked_until);
        ("unique_key", opt str d.unique_key);
        ("metadata", `Assoc d.metadata);
        ("cancel_requested_at", opt (fun f -> `Float f) d.cancel_requested_at);
        ( "workflow",
          opt
            (fun (id, task) ->
              `Assoc [ ("id", `String id); ("task", `String task) ])
            d.workflow );
        ("deps", `List (List.map str d.deps));
        ("blocked_by", opt str d.blocked_by);
        ( "errors",
          `List
            (List.map
               (fun (f : Errand.Admin.failure) ->
                 `Assoc
                   [
                     ("at", opt (fun t -> `Float t) f.at);
                     ("attempt", `Int f.attempt);
                     ("error", `String f.error);
                   ])
               d.errors) );
      ])

(* ---------- running a command ---------- *)

type env = { out : Format.formatter; err : Format.formatter }

(* Exit codes, besides cmdliner's own. *)
let ok = 0
let not_changed = 1 (* something asked for couldn't be done *)
let failed = 3 (* the database *)

let fail env fmt =
  Format.kasprintf
    (fun m ->
      Format.fprintf env.err "errand: %s@." m;
      failed)
    fmt

(* Runs [f] on a connection to [url], and turns its database errors into a
   message and an exit code. *)
let with_db env url f =
  match url with
  | None ->
      Format.fprintf env.err
        "errand: no database: give --database-url, or set DATABASE_URL@.";
      Cmd.Exit.cli_error
  | Some url ->
      Lwt_main.run
        (let* r =
           Caqti_lwt_unix.with_connection (Uri.of_string url) (fun c ->
               let* code = f c in
               Lwt.return_ok code)
         in
         match r with
         | Ok code -> Lwt.return code
         | Error e -> Lwt.return (fail env "%s" (Caqti_error.show e)))
      |> fun code ->
      Format.pp_print_flush env.out ();
      code

(* A statement's result, or out of the command with its error. *)
exception Db of Caqti_error.t

let get p =
  let* r = p in
  match r with
  | Ok x -> Lwt.return x
  | Error e -> Lwt.fail (Db (e :> Caqti_error.t))

let run_db env url f =
  with_db env url (fun c ->
      Lwt.catch
        (fun () -> f c)
        (function
          | Db e -> Lwt.return (fail env "%s" (Caqti_error.show e))
          | e -> Lwt.fail e))

(* ---------- arguments ---------- *)

let database_url =
  let env =
    Cmd.Env.info "DATABASE_URL"
      ~doc:"The database, when $(b,--database-url) isn't given."
  in
  Arg.(
    value
    & opt (some string) None
    & info [ "d"; "database-url" ] ~env ~docv:"URL"
        ~doc:
          "The PostgreSQL database, as a URI: \
           $(i,postgresql://user:pass@host/db).")

let json_flag =
  Arg.(value & flag & info [ "json" ] ~doc:"Print JSON instead of text.")

let limit default =
  Arg.(
    value & opt int default
    & info [ "n"; "limit" ] ~docv:"N" ~doc:"At most $(docv).")

let ids =
  Arg.(non_empty & pos_all int [] & info [] ~docv:"ID" ~doc:"A job's id.")

let queues_arg =
  Arg.(
    non_empty & pos_all string [] & info [] ~docv:"QUEUE" ~doc:"A queue's name.")

let states =
  [ "pending"; "available"; "running"; "completed"; "discarded"; "cancelled" ]

(* ---------- the commands ---------- *)

let schema env =
  let run () =
    Format.fprintf env.out "%s@?" Errand.schema;
    ok
  in
  let term = Term.(const run $ const ()) in
  Cmd.v
    (Cmd.info "schema"
       ~doc:"Print the SQL that makes errand's tables, to copy into migrations.")
    term

let install env =
  let run url =
    run_db env url (fun c ->
        let* () = get (Errand.install c) in
        Format.fprintf env.out "The tables are up to date.@\n";
        Lwt.return ok)
  in
  Cmd.v
    (Cmd.info "install"
       ~doc:
         "Make errand's tables, or bring a database's up to date. Safe to run \
          again.")
    Term.(const run $ database_url)

let status env =
  let run url json =
    run_db env url (fun c ->
        let* counts = get (Errand.Admin.counts c) in
        let* queues = get (Errand.Admin.queues c) in
        let* leader = get (Errand.Admin.leader c) in
        let now = Unix.gettimeofday () in
        let count q s =
          List.fold_left
            (fun n (q', s', k) -> if q = q' && s = s' then n + k else n)
            0 counts
        in
        let paused q =
          List.find_map
            (fun (x : Errand.Admin.queue) ->
              if x.name = q then x.paused_at else None)
            queues
        in
        let names = List.map (fun (q : Errand.Admin.queue) -> q.name) queues in
        if json then
          print_json env.out
            (`Assoc
               [
                 ( "queues",
                   `List
                     (List.map
                        (fun q ->
                          `Assoc
                            ([
                               ("name", `String q);
                               ("paused_at", opt (fun t -> `Float t) (paused q));
                             ]
                            @ List.map (fun s -> (s, `Int (count q s))) states))
                        names) );
                 ( "leader",
                   opt
                     (fun (l : Errand.Admin.leader) ->
                       `Assoc
                         [
                           ("worker", `String l.worker);
                           ("elected_at", `Float l.elected_at);
                           ("expires_at", `Float l.expires_at);
                         ])
                     leader );
               ])
        else begin
          if names = [] then Format.fprintf env.out "No jobs.@\n"
          else
            table env.out
              (("queue" :: states) @ [ "" ])
              (List.map
                 (fun q ->
                   (q :: List.map (fun s -> string_of_int (count q s)) states)
                   @ [
                       (match paused q with
                       | Some t -> "paused " ^ relative ~now t
                       | None -> "");
                     ])
                 names);
          Format.fprintf env.out "@\n%s@\n"
            (match leader with
            | None -> "No worker leads: none is running."
            | Some l ->
                Printf.sprintf "Leader: %s, since %s." l.worker
                  (relative ~now l.elected_at))
        end;
        Lwt.return ok)
  in
  Cmd.v
    (Cmd.info "status"
       ~doc:
         "How many jobs there are in each queue and state, which queues are \
          paused, and which worker leads.")
    Term.(const run $ database_url $ json_flag)

let list_cmd env =
  let state =
    Arg.(
      value
      & opt (some (enum (List.map (fun s -> (s, s)) states))) None
      & info [ "s"; "state" ] ~docv:"STATE" ~doc:"Only jobs in $(docv).")
  and filter names docv doc =
    Arg.(value & opt (some string) None & info names ~docv ~doc)
  in
  let queue = filter [ "q"; "queue" ] "QUEUE" "Only jobs in $(docv)."
  and kind = filter [ "k"; "kind" ] "KIND" "Only jobs of $(docv)."
  and tag = filter [ "t"; "tag" ] "TAG" "Only jobs with $(docv)." in
  let run url state queue kind tag limit json =
    run_db env url (fun c ->
        let* jobs = get (Errand.Admin.list ?state ?queue ?kind ?tag ~limit c) in
        if json then print_json env.out (`List (List.map info_json jobs))
        else if jobs = [] then Format.fprintf env.out "No jobs.@\n"
        else
          table env.out
            [ "id"; "kind"; "queue"; "state"; "attempts"; "last error" ]
            (List.map
               (fun (j : Errand.Admin.info) ->
                 [
                   string_of_int j.id;
                   j.kind;
                   j.queue;
                   j.state;
                   Printf.sprintf "%d/%d" j.attempt j.max_attempts;
                   Option.fold ~none:"" ~some:one_line j.last_error;
                 ])
               jobs);
        Lwt.return ok)
  in
  Cmd.v
    (Cmd.info "list" ~doc:"The newest jobs.")
    Term.(
      const run $ database_url $ state $ queue $ kind $ tag $ limit 50
      $ json_flag)

let show env =
  let id =
    Arg.(
      required & pos 0 (some int) None & info [] ~docv:"ID" ~doc:"The job's id.")
  in
  let run url id json =
    run_db env url (fun c ->
        let* d = get (Errand.Admin.get c id) in
        match d with
        | None ->
            Format.fprintf env.err "errand: there is no job %d@." id;
            Lwt.return not_changed
        | Some d when json ->
            print_json env.out (detail_json d);
            Lwt.return ok
        | Some d ->
            let now = Unix.gettimeofday () in
            let o = env.out in
            let field k v = Format.fprintf o "%-14s %s@\n" k v in
            Format.fprintf o "Job %d: %s, %s@\n@\n" d.info.id d.info.kind
              d.info.state;
            field "queue" d.info.queue;
            field "attempts"
              (Printf.sprintf "%d of %d" d.info.attempt d.info.max_attempts);
            field "priority" (string_of_int d.priority);
            field "created" (when_ ~now (Some d.created_at));
            field
              (if d.info.state = "available" then "due" else "last taken")
              (when_ ~now (Some d.run_at));
            field "finished" (when_ ~now d.finished_at);
            Option.iter (field "worker") d.locked_by;
            Option.iter
              (fun t -> field "lease until" (when_ ~now (Some t)))
              d.locked_until;
            Option.iter
              (fun t -> field "cancel asked" (when_ ~now (Some t)))
              d.cancel_requested_at;
            Option.iter (field "unique key") d.unique_key;
            if d.info.tags <> [] then
              field "tags" (String.concat ", " d.info.tags);
            Option.iter
              (fun (w, task) ->
                field "workflow" (Printf.sprintf "%s, task %s" w task))
              d.workflow;
            if d.deps <> [] then field "waits for" (String.concat ", " d.deps);
            Option.iter
              (fun t -> field "cancelled by" (t ^ ", which failed"))
              d.blocked_by;
            Format.fprintf o "@\nArgument:@\n  %s@\n" d.args;
            if d.metadata <> [] then
              Format.fprintf o "@\nMetadata:@\n  %s@\n"
                (Yojson.Safe.to_string (`Assoc d.metadata));
            if d.errors <> [] then begin
              Format.fprintf o "@\nErrors:@\n";
              List.iter
                (fun (f : Errand.Admin.failure) ->
                  Format.fprintf o "  %d. %s%s@\n" f.attempt
                    (match f.at with
                    | Some t -> Printf.sprintf "[%s UTC] " (stamp t)
                    | None -> "")
                    f.error)
                d.errors
            end;
            Lwt.return ok)
  in
  Cmd.v
    (Cmd.info "show"
       ~doc:"Everything about one job: its argument, metadata and errors.")
    Term.(const run $ database_url $ id $ json_flag)

(* Does [f] to each, says which it couldn't. *)
let each env url items f ~describe =
  run_db env url (fun c ->
      let* missed =
        Lwt_list.fold_left_s
          (fun missed item ->
            let* changed = get (f c item) in
            Format.fprintf env.out "%s@\n" (describe item changed);
            Lwt.return (if changed then missed else missed + 1))
          0 items
      in
      Lwt.return (if missed = 0 then ok else not_changed))

let cancel env =
  (* Whether it was running, for what to say: read before, so a job that
     finishes meanwhile is said to be asked to stop, which it was. *)
  let cancel c id =
    let open Lwt_result.Syntax in
    let* before = Errand.Admin.get c id in
    let+ changed = Errand.Admin.cancel c id in
    let running =
      match before with Some d -> d.info.state = "running" | None -> false
    in
    (changed, running)
  in
  let run url ids =
    run_db env url (fun c ->
        let* missed =
          Lwt_list.fold_left_s
            (fun missed id ->
              let* changed, running = get (cancel c id) in
              Format.fprintf env.out "Job %d: %s@\n" id
                (match (changed, running) with
                | true, true ->
                    "asked to stop: its worker cancels it, and then it is \
                     cancelled."
                | true, false -> "cancelled."
                | false, _ ->
                    "not cancelled: it has finished, or there is no such job.");
              Lwt.return (if changed then missed else missed + 1))
            0 ids
        in
        Lwt.return (if missed = 0 then ok else not_changed))
  in
  Cmd.v
    (Cmd.info "cancel"
       ~doc:
         "Cancel jobs. A waiting job is cancelled at once. A running one is \
          asked to stop: its worker cancels it, and it is then cancelled \
          rather than retried.")
    Term.(const run $ database_url $ ids)

let retry env =
  let run url ids =
    each env url ids Errand.Admin.retry ~describe:(fun id changed ->
        if changed then
          Printf.sprintf "Job %d: due again, with all its attempts." id
        else
          Printf.sprintf "Job %d: not retried: it isn't discarded or cancelled."
            id)
  in
  Cmd.v
    (Cmd.info "retry"
       ~doc:"Make discarded or cancelled jobs due now, with all their attempts.")
    Term.(const run $ database_url $ ids)

let pause env =
  let run url queues =
    each env url queues
      (fun c q -> Lwt_result.map (fun () -> true) (Errand.Admin.pause c q))
      ~describe:(fun q _ -> Printf.sprintf "Queue %s: paused." q)
  in
  Cmd.v
    (Cmd.info "pause"
       ~doc:
         "Pause queues: no worker takes their jobs until they are resumed. \
          Jobs running go on, and jobs are still enqueued.")
    Term.(const run $ database_url $ queues_arg)

let resume env =
  let run url queues =
    each env url queues
      (fun c q -> Lwt_result.map (fun () -> true) (Errand.Admin.resume c q))
      ~describe:(fun q _ -> Printf.sprintf "Queue %s: resumed." q)
  in
  Cmd.v
    (Cmd.info "resume" ~doc:"Resume paused queues.")
    Term.(const run $ database_url $ queues_arg)

(* ---------- workflows ---------- *)

let workflow_id =
  Arg.(
    required
    & pos 0 (some string) None
    & info [] ~docv:"ID" ~doc:"The workflow's id.")

let workflow_list env =
  let run url limit json =
    run_db env url (fun c ->
        let* ws = get (Errand.Workflow.list ~limit c) in
        let now = Unix.gettimeofday () in
        if json then
          print_json env.out
            (`List
               (List.map
                  (fun (w : Errand.Workflow.summary) ->
                    `Assoc
                      [
                        ("id", `String w.id);
                        ("name", opt str w.name);
                        ("attempt", `Int w.attempt);
                        ("created_at", `Float w.created_at);
                        ( "counts",
                          `Assoc (List.map (fun (s, n) -> (s, `Int n)) w.counts)
                        );
                      ])
                  ws))
        else if ws = [] then Format.fprintf env.out "No workflows.@\n"
        else
          table env.out
            [ "id"; "name"; "created"; "tasks" ]
            (List.map
               (fun (w : Errand.Workflow.summary) ->
                 [
                   w.id;
                   Option.value w.name ~default:"";
                   relative ~now w.created_at;
                   String.concat ", "
                     (List.map
                        (fun (s, n) -> Printf.sprintf "%d %s" n s)
                        w.counts);
                 ])
               ws);
        Lwt.return ok)
  in
  Cmd.v
    (Cmd.info "list" ~doc:"The newest workflows.")
    Term.(const run $ database_url $ limit 50 $ json_flag)

let workflow_show env =
  let run url id json =
    run_db env url (fun c ->
        let* w = get (Errand.Workflow.load c id) in
        match w with
        | None ->
            Format.fprintf env.err "errand: there is no workflow %s@." id;
            Lwt.return not_changed
        | Some w ->
            let now = Unix.gettimeofday () in
            if json then
              print_json env.out
                (`Assoc
                   [
                     ("id", `String w.id);
                     ("name", opt str w.name);
                     ("attempt", `Int w.attempt);
                     ("created_at", `Float w.created_at);
                     ( "tasks",
                       `List
                         (List.map
                            (fun (t : Errand.Workflow.task_info) ->
                              `Assoc
                                [
                                  ("job", `Int t.job);
                                  ("task", `String t.task);
                                  ("kind", `String t.kind);
                                  ("state", `String t.state);
                                  ("attempt", `Int t.attempt);
                                  ("deps", `List (List.map str t.deps));
                                  ("condition", opt str t.condition);
                                  ("output", opt str t.output);
                                  ("last_error", opt str t.last_error);
                                ])
                            w.tasks) );
                   ])
            else begin
              Format.fprintf env.out "Workflow %s%s, run %d, created %s@\n@\n"
                w.id
                (match w.name with Some n -> " (" ^ n ^ ")" | None -> "")
                w.attempt
                (relative ~now w.created_at);
              table env.out
                [ "job"; "task"; "kind"; "state"; "waits for"; "last error" ]
                (List.map
                   (fun (t : Errand.Workflow.task_info) ->
                     [
                       string_of_int t.job;
                       t.task;
                       t.kind;
                       t.state;
                       String.concat ", " t.deps;
                       Option.fold ~none:"" ~some:one_line t.last_error;
                     ])
                   w.tasks)
            end;
            Lwt.return ok)
  in
  Cmd.v
    (Cmd.info "show" ~doc:"A workflow and each of its tasks.")
    Term.(const run $ database_url $ workflow_id $ json_flag)

let workflow_cancel env =
  let run url id =
    run_db env url (fun c ->
        let* n = get (Errand.Workflow.cancel c id) in
        Format.fprintf env.out "Workflow %s: %d tasks cancelled.@\n" id n;
        Lwt.return ok)
  in
  Cmd.v
    (Cmd.info "cancel"
       ~doc:
         "Cancel a workflow's tasks that are waiting. Those running go on to \
          their end.")
    Term.(const run $ database_url $ workflow_id)

let workflow_retry env =
  let mode =
    Arg.(
      value
      & opt
          (enum
             [
               ("all", `All);
               ("failed", `Failed);
               ("failed-and-downstream", `Failed_and_downstream);
             ])
          `All
      & info [ "mode" ] ~docv:"MODE"
          ~doc:
            "Which tasks: $(b,all), $(b,failed) (discarded and cancelled), or \
             $(b,failed-and-downstream) (those and every task after them).")
  and reset =
    Arg.(
      value & flag
      & info [ "reset-history" ] ~doc:"Forget the tasks' errors too.")
  in
  let run url id mode reset_history =
    run_db env url (fun c ->
        let* r = get (Errand.Workflow.retry ~mode ~reset_history c id) in
        match r with
        | `Retried n ->
            Format.fprintf env.out "Workflow %s: %d tasks run again.@\n" id n;
            Lwt.return ok
        | `Still_running ->
            Format.fprintf env.err
              "errand: workflow %s has tasks still to finish: cancel it, or \
               wait@."
              id;
            Lwt.return not_changed
        | `No_such_workflow ->
            Format.fprintf env.err "errand: there is no workflow %s@." id;
            Lwt.return not_changed)
  in
  Cmd.v
    (Cmd.info "retry"
       ~doc:"Run a workflow again, once none of its tasks is still to finish.")
    Term.(const run $ database_url $ workflow_id $ mode $ reset)

let workflow env =
  Cmd.group
    (Cmd.info "workflow" ~doc:"Workflows: list, show, cancel or retry one.")
    [
      workflow_list env;
      workflow_show env;
      workflow_cancel env;
      workflow_retry env;
    ]

(* ---------- all of it ---------- *)

let command env =
  let exits =
    Cmd.Exit.info not_changed
      ~doc:
        "when something asked for couldn't be done: a job that had finished, a \
         workflow still running, one that doesn't exist."
    :: Cmd.Exit.info failed
         ~doc:"when the database couldn't be reached or failed."
    :: Cmd.Exit.defaults
  in
  Cmd.group
    (Cmd.info "errand" ~version:"%%VERSION%%" ~exits
       ~doc:"Look after errand's job tables."
       ~man:
         [
           `S Manpage.s_description;
           `P
             "Every command but $(b,schema) works on the database given by \
              $(b,--database-url), or $(b,DATABASE_URL).";
         ])
    [
      schema env;
      install env;
      status env;
      list_cmd env;
      show env;
      cancel env;
      retry env;
      pause env;
      resume env;
      workflow env;
    ]

let main ?(out = Format.std_formatter) ?(err = Format.err_formatter) ?argv () =
  let env = { out; err } in
  let code = Cmd.eval' ~help:out ~err ?argv (command env) in
  Format.pp_print_flush out ();
  Format.pp_print_flush err ();
  code
