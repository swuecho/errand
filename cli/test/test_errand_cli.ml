(* The errand program, against PostgreSQL when ERRAND_TEST_PG_URL is set. *)

open Lwt.Infix

let fail_db e = Alcotest.fail (Caqti_error.show e)
let ok = function Ok x -> x | Error e -> fail_db e

(* Runs [errand args], and gives its exit code, what it printed and what it
   printed as errors. *)
let errand url args =
  let out = Buffer.create 256 and err = Buffer.create 256 in
  let code =
    Errand_cli.main
      ~out:(Format.formatter_of_buffer out)
      ~err:(Format.formatter_of_buffer err)
      ~argv:(Array.of_list (("errand" :: args) @ [ "--database-url"; url ]))
      ()
  in
  (code, Buffer.contents out, Buffer.contents err)

let contains ~sub s =
  let n = String.length sub and m = String.length s in
  let rec go i = i + n <= m && (String.sub s i n = sub || go (i + 1)) in
  go 0

let check_has what sub s =
  if not (contains ~sub s) then Alcotest.failf "%s: no %S in:\n%s" what sub s

let exec (db : Errand.db) sql =
  db.use (fun (module C : Caqti_lwt.CONNECTION) ->
      C.exec
        (Caqti_request.create ~oneshot:true Caqti_type.unit Caqti_type.unit
           Caqti_mult.zero (fun _ -> Caqti_query.L sql))
        ())
  >|= ok

let number name =
  Errand.kind name
    ~backoff:(fun _ -> 0.)
    ~max_attempts:1 ~encode:string_of_int
    ~decode:(fun s -> Ok (int_of_string s))

let with_db url f () =
  match Caqti_lwt_unix.connect_pool (Uri.of_string url) with
  | Error e -> fail_db e
  | Ok pool ->
      let db = { Errand.use = (fun f -> Caqti_lwt_unix.Pool.use f pool) } in
      Lwt_main.run
        (exec db
           "DROP TABLE IF EXISTS errand_jobs, errand_periodic, \
            errand_workflows, errand_queues, errand_leader");
      f db;
      Lwt_main.run (Caqti_lwt_unix.Pool.drain pool)

let run p = Lwt_main.run p

let test_install url db =
  let code, out, _ = errand url [ "install" ] in
  Alcotest.(check int) "installed" 0 code;
  check_has "install" "up to date" out;
  let code, _, _ = errand url [ "install" ] in
  Alcotest.(check int) "again" 0 code;
  let code, out, _ = errand url [ "status" ] in
  Alcotest.(check int) "status" 0 code;
  check_has "an empty table" "No jobs." out;
  check_has "no leader" "No worker leads" out;
  ignore db

let test_jobs url (db : Errand.db) =
  ignore (errand url [ "install" ]);
  let welcome = number "welcome" and report = number "report" in
  let enqueue ?queue ?tags k n =
    run (db.use (fun c -> Errand.enqueue ?queue ?tags c k n))
    |> ok |> Option.get
  in
  let a = enqueue welcome 1 ~tags:[ "vip" ] in
  let b = enqueue report 2 ~queue:"slow" in
  let failing = enqueue report 3 ~queue:"slow" in
  let _ =
    run
      (Errand.drain ~queues:[ "slow" ] db
         [
           Errand.handle report (fun _ n ->
               if n = 3 then Lwt.return_error (`Discard "no <data>")
               else Lwt.return_ok ());
         ])
    |> ok
  in
  (* status *)
  let code, out, _ = errand url [ "status" ] in
  Alcotest.(check int) "status" 0 code;
  check_has "status: a row for each queue" "default" out;
  check_has "status" "slow" out;
  let code, out, _ = errand url [ "status"; "--json" ] in
  Alcotest.(check int) "status --json" 0 code;
  let json = Yojson.Safe.from_string out in
  let open Yojson.Safe.Util in
  let slow =
    member "queues" json |> to_list
    |> List.find (fun q -> member "name" q |> to_string = "slow")
  in
  Alcotest.(check (pair int int))
    "slow: completed and discarded" (1, 1)
    (member "completed" slow |> to_int, member "discarded" slow |> to_int);
  (* list *)
  let code, out, _ = errand url [ "list"; "--state"; "discarded" ] in
  Alcotest.(check int) "list" 0 code;
  check_has "list: the discarded job" (string_of_int failing) out;
  check_has "list: its error" "no <data>" out;
  let _, out, _ = errand url [ "list"; "--tag"; "vip"; "--json" ] in
  Alcotest.(check (list int))
    "list by tag" [ a ]
    (Yojson.Safe.from_string out
    |> to_list
    |> List.map (fun j -> member "id" j |> to_int));
  let code, _, err = errand url [ "list"; "--state"; "nonsense" ] in
  Alcotest.(check bool) "a state that isn't one" true (code <> 0 && err <> "");
  (* show *)
  let code, out, _ = errand url [ "show"; string_of_int failing ] in
  Alcotest.(check int) "show" 0 code;
  check_has "show: the kind" "report" out;
  check_has "show: the error, with its attempt" "1. [" out;
  let _, out, _ = errand url [ "show"; string_of_int a; "--json" ] in
  Alcotest.(check (list string))
    "show --json: tags" [ "vip" ]
    (Yojson.Safe.from_string out
    |> member "tags" |> to_list |> List.map to_string);
  let code, _, err = errand url [ "show"; "999999" ] in
  Alcotest.(check int) "no such job" 1 code;
  check_has "no such job" "no job 999999" err;
  (* cancel and retry *)
  let code, out, _ = errand url [ "cancel"; string_of_int a ] in
  Alcotest.(check int) "cancel" 0 code;
  check_has "cancel" "cancelled" out;
  let code, out, _ =
    errand url [ "cancel"; string_of_int a; string_of_int b ]
  in
  Alcotest.(check int) "cancelling finished jobs" 1 code;
  check_has "cancel: says which" "not cancelled" out;
  let code, _, _ =
    errand url [ "retry"; string_of_int failing; string_of_int a ]
  in
  Alcotest.(check int) "retry" 0 code;
  let code, _, _ = errand url [ "retry"; string_of_int b ] in
  Alcotest.(check int) "retry a completed job" 1 code;
  let _, out, _ = errand url [ "list"; "--state"; "available"; "--json" ] in
  Alcotest.(check (list int))
    "retried: due again"
    (List.sort compare [ a; failing ])
    (Yojson.Safe.from_string out
    |> to_list
    |> List.map (fun j -> member "id" j |> to_int)
    |> List.sort compare)

let test_cancel_running url (db : Errand.db) =
  ignore (errand url [ "install" ]);
  let k = number "long" in
  let id = run (db.use (fun c -> Errand.enqueue c k 1)) |> ok |> Option.get in
  run
    (exec db
       (Printf.sprintf
          "UPDATE errand_jobs SET state = 'running', locked_by = 'w', \
           locked_until = now() + interval '1 min' WHERE id = %d"
          id));
  let code, out, _ = errand url [ "cancel"; string_of_int id ] in
  Alcotest.(check int) "cancel a running job" 0 code;
  check_has "says it was asked to stop" "asked to stop" out;
  let _, out, _ = errand url [ "show"; string_of_int id ] in
  check_has "show: cancel asked" "cancel asked" out;
  let _, out, _ = errand url [ "status" ] in
  if contains ~sub:" \n" out then Alcotest.failf "trailing spaces in:\n%s" out

let test_pause url (db : Errand.db) =
  ignore (errand url [ "install" ]);
  let code, out, _ = errand url [ "pause"; "mail"; "slow" ] in
  Alcotest.(check int) "pause" 0 code;
  check_has "pause" "Queue mail: paused." out;
  let _, out, _ = errand url [ "status" ] in
  check_has "status: paused" "paused" out;
  let k = Errand.kind "m" ~queue:"mail" ~encode:Fun.id ~decode:Result.ok in
  ignore (run (db.use (fun c -> Errand.enqueue c k "x")) |> ok);
  let n =
    run (Errand.drain db [ Errand.handle k (fun _ _ -> Lwt.return_ok ()) ])
    |> ok
  in
  Alcotest.(check int) "nothing taken while paused" 0 n;
  let code, _, _ = errand url [ "resume"; "mail" ] in
  Alcotest.(check int) "resume" 0 code;
  let n =
    run (Errand.drain db [ Errand.handle k (fun _ _ -> Lwt.return_ok ()) ])
    |> ok
  in
  Alcotest.(check int) "taken once resumed" 1 n

let test_workflows url (db : Errand.db) =
  ignore (errand url [ "install" ]);
  let k = number "step" in
  let w = Errand.Workflow.create ~id:"wf-1" ~name:"Two steps" () in
  let a = Errand.Workflow.add w "a" k 1 in
  let _ = Errand.Workflow.add w "b" ~after:[ a ] k 2 in
  ignore (run (db.use (fun c -> Errand.Workflow.enqueue c w)) |> ok);
  let code, out, _ = errand url [ "workflow"; "list" ] in
  Alcotest.(check int) "workflow list" 0 code;
  check_has "the workflow" "wf-1" out;
  check_has "its name" "Two steps" out;
  let code, out, _ = errand url [ "workflow"; "show"; "wf-1" ] in
  Alcotest.(check int) "workflow show" 0 code;
  check_has "task a" "available" out;
  check_has "task b waits" "pending" out;
  let code, _, err = errand url [ "workflow"; "retry"; "wf-1" ] in
  Alcotest.(check int) "retry while it runs" 1 code;
  check_has "says why" "still to finish" err;
  let code, out, _ = errand url [ "workflow"; "cancel"; "wf-1" ] in
  Alcotest.(check int) "cancel" 0 code;
  check_has "cancel" "2 tasks cancelled" out;
  let code, out, _ =
    errand url [ "workflow"; "retry"; "wf-1"; "--mode"; "failed" ]
  in
  Alcotest.(check int) "retry" 0 code;
  check_has "retry" "2 tasks run again" out;
  let code, _, _ = errand url [ "workflow"; "show"; "nope" ] in
  Alcotest.(check int) "no such workflow" 1 code

let test_no_database () =
  let out = Buffer.create 16 and err = Buffer.create 16 in
  let code =
    Errand_cli.main
      ~out:(Format.formatter_of_buffer out)
      ~err:(Format.formatter_of_buffer err)
      ~argv:[| "errand"; "status" |] ()
  in
  if Sys.getenv_opt "DATABASE_URL" = None then begin
    Alcotest.(check int) "a usage error" 124 code;
    check_has "says so" "no database" (Buffer.contents err)
  end;
  let code, _, err =
    errand "postgresql://nobody@127.0.0.1:1/none" [ "status" ]
  in
  Alcotest.(check int) "a database that isn't there" 3 code;
  check_has "says so" "errand:" err

let test_schema () =
  let out = Buffer.create 4096 in
  let code =
    Errand_cli.main
      ~out:(Format.formatter_of_buffer out)
      ~argv:[| "errand"; "schema" |] ()
  in
  Alcotest.(check int) "schema" 0 code;
  Alcotest.(check string) "the schema" Errand.schema (Buffer.contents out)

let () =
  let t name f = Alcotest.test_case name `Quick f in
  Alcotest.run "errand-cli"
    [
      ("plain", [ t "schema" test_schema; t "no database" test_no_database ]);
      ( "postgres",
        match Sys.getenv_opt "ERRAND_TEST_PG_URL" with
        | None ->
            [ t "set ERRAND_TEST_PG_URL to run" (fun () -> Alcotest.skip ()) ]
        | Some url ->
            let t name f = t name (with_db url (f url)) in
            [
              t "install and status" test_install;
              t "jobs" test_jobs;
              t "cancelling a running job" test_cancel_running;
              t "queues" test_pause;
              t "workflows" test_workflows;
            ] );
    ]
