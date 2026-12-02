(* Errand against PostgreSQL, when ERRAND_TEST_PG_URL is set (see
   scripts/test-pg.sh); schedules and the default backoff without one. *)

open Lwt.Infix

module type CONN = Caqti_lwt.CONNECTION

let fail_db e = Alcotest.fail (Caqti_error.show e)
let ok = function Ok x -> x | Error e -> fail_db e
let ok_lwt p = p >|= ok

(* A kind of job with what runs it: most tests want both. *)
type 'a both = { kind : 'a Errand.kind; handler : Errand.handler }

(* A kind whose argument is a number; no wait between attempts. *)
let number ?queue ?max_attempts ?timeout ?(backoff = fun _ -> 0.) name =
  Errand.kind ?queue ?max_attempts ?timeout ~backoff ~encode:string_of_int
    ~decode:(fun s ->
      Option.to_result ~none:"not a number" (int_of_string_opt s))
    name

let number_job ?queue ?max_attempts ?timeout ?backoff name run =
  let kind = number ?queue ?max_attempts ?timeout ?backoff name in
  { kind; handler = Errand.handle kind run }

(* A kind whose argument is any text. *)
let text name =
  Errand.kind ~backoff:(fun _ -> 0.) ~encode:Fun.id ~decode:Result.ok name

let exec (db : Errand.db) sql =
  ok_lwt
    (db.use (fun (module C : CONN) ->
         C.exec
           (Caqti_request.create ~oneshot:true Caqti_type.unit Caqti_type.unit
              Caqti_mult.zero (fun _ -> Caqti_query.L sql))
           ()))

let enqueue_kind ?at ?delay ?priority ?unique_key (db : Errand.db) kind arg =
  ok_lwt
    (db.use (fun c ->
         Errand.enqueue ?at ?delay ?priority ?unique_key c kind arg))

let enqueue ?at ?delay ?priority ?unique_key db job arg =
  enqueue_kind ?at ?delay ?priority ?unique_key db job.kind arg

let jobs ?state (db : Errand.db) =
  ok_lwt (db.use (fun c -> Errand.Admin.list ?state c))

let job (db : Errand.db) id =
  jobs db >|= fun all ->
  match List.find_opt (fun (j : Errand.Admin.info) -> j.id = id) all with
  | Some j -> j
  | None -> Alcotest.failf "job %d is gone" id

let state db id = job db id >|= fun j -> j.state
let drain db js = ok_lwt (Errand.drain db js)

(* Looks every 10ms until [cond] holds. *)
let wait_until ?(timeout = 10.) what cond =
  let deadline = Unix.gettimeofday () +. timeout in
  let rec go () =
    cond () >>= function
    | true -> Lwt.return_unit
    | false ->
        if Unix.gettimeofday () > deadline then
          Alcotest.failf "still waiting after %gs: %s" timeout what
        else Lwt_unix.sleep 0.01 >>= go
  in
  go ()

(* Fresh tables for each test, on a pool as a program would have. *)
let with_db url f () =
  Lwt_main.run
    (match Caqti_lwt_unix.connect_pool (Uri.of_string url) with
    | Error e -> fail_db e
    | Ok pool ->
        let db = { Errand.use = (fun f -> Caqti_lwt_unix.Pool.use f pool) } in
        exec db
          "DROP TABLE IF EXISTS errand_jobs, errand_periodic, \
           errand_workflows, errand_queues, errand_leader"
        >>= fun () ->
        ok_lwt (db.use Errand.install) >>= fun () ->
        (* Safe to run again. *)
        ok_lwt (db.use Errand.install) >>= fun () ->
        f db >>= fun () -> Caqti_lwt_unix.Pool.drain pool)

let check_state db id expected what =
  state db id >|= Alcotest.(check string) what expected

(* ---------- enqueue and run ---------- *)

let test_runs db =
  let seen = ref [] in
  let double =
    number_job "double" (fun (ctx : Errand.ctx) n ->
        seen := (n * 2, ctx.attempt, ctx.queue) :: !seen;
        Lwt.return_ok ())
  in
  enqueue db double 21 >>= fun id ->
  let id = Option.get id in
  check_state db id "available" "waiting" >>= fun () ->
  drain db [ double.handler ] >>= fun n ->
  Alcotest.(check int) "one job was run" 1 n;
  Alcotest.(check (list (triple int int string)))
    "with its argument, as a first attempt"
    [ (42, 1, "default") ]
    !seen;
  check_state db id "completed" "done" >>= fun () ->
  drain db [ double.handler ] >|= Alcotest.(check int) "and not again" 0

let test_transaction (db : Errand.db) =
  let noop = number_job "noop" (fun _ _ -> Lwt.return_ok ()) in
  ok_lwt
    (db.use (fun ((module C : CONN) as c) ->
         let ( let* ) = Lwt_result.bind in
         let* () = C.start () in
         let* _ = Errand.enqueue c noop.kind 1 in
         C.rollback ()))
  >>= fun () ->
  jobs db >>= fun all ->
  Alcotest.(check int) "rolled back with its transaction" 0 (List.length all);
  ok_lwt
    (db.use (fun ((module C : CONN) as c) ->
         C.with_transaction (fun () ->
             Lwt_result.map ignore (Errand.enqueue c noop.kind 1))))
  >>= fun () ->
  jobs db >|= fun all ->
  Alcotest.(check int) "committed with its transaction" 1 (List.length all)

let test_delay_priority db =
  let order = ref [] in
  let note =
    number_job "note" (fun _ n ->
        order := n :: !order;
        Lwt.return_ok ())
  in
  enqueue db note 1 >>= fun _ ->
  enqueue ~priority:5 db note 2 >>= fun _ ->
  enqueue ~priority:(-1) db note 3 >>= fun _ ->
  enqueue ~delay:3600. db note 4 >>= fun later ->
  drain db [ note.handler ] >>= fun n ->
  Alcotest.(check int) "the one for later isn't run" 3 n;
  Alcotest.(check (list int))
    "the most urgent first" [ 2; 1; 3 ] (List.rev !order);
  check_state db (Option.get later) "available" "still waiting"

let test_unique db =
  let noop = number_job "noop" (fun _ _ -> Lwt.return_ok ()) in
  enqueue ~unique_key:"report" db noop 1 >>= fun first ->
  enqueue ~unique_key:"report" db noop 2 >>= fun second ->
  enqueue ~unique_key:"other" db noop 3 >>= fun other ->
  Alcotest.(check bool) "the first is added" true (first <> None);
  Alcotest.(check bool) "the second isn't" true (second = None);
  Alcotest.(check bool) "another key is" true (other <> None);
  drain db [ noop.handler ] >>= fun _ ->
  enqueue ~unique_key:"report" db noop 4 >|= fun again ->
  Alcotest.(check bool)
    "free again once the first has finished" true (again <> None)

(* ---------- when a job doesn't finish ---------- *)

let test_retries db =
  let flaky =
    number_job "flaky" (fun (ctx : Errand.ctx) fail_until ->
        if ctx.attempt < fail_until then Lwt.return_error (`Retry "not yet")
        else Lwt.return_ok ())
  in
  enqueue db flaky 3 >>= fun id ->
  drain db [ flaky.handler ] >>= fun n ->
  Alcotest.(check int) "run until it worked" 3 n;
  job db (Option.get id) >>= fun j ->
  Alcotest.(check (triple string int (option string)))
    "done on the third attempt, the last error kept"
    ("completed", 3, Some "not yet")
    (j.state, j.attempt, j.last_error);
  let hopeless =
    number_job ~max_attempts:2 "hopeless" (fun _ _ ->
        Lwt.return_error (`Retry "no"))
  in
  enqueue db hopeless 0 >>= fun id ->
  drain db [ hopeless.handler ] >>= fun n ->
  Alcotest.(check int) "as many times as it may" 2 n;
  check_state db (Option.get id) "discarded" "then given up on"

let test_outcomes db =
  let raises =
    number_job ~max_attempts:1 "raises" (fun _ _ -> failwith "boom")
  in
  let raises_now =
    number_job ~max_attempts:1 "raises_now" (fun _ _ -> raise Not_found)
  in
  let gives_up =
    number_job "gives_up" (fun _ _ -> Lwt.return_error (`Discard "pointless"))
  in
  let snoozes =
    number_job "snoozes" (fun _ _ -> Lwt.return_error (`Snooze 3600.))
  in
  let unreadable =
    let kind =
      Errand.kind "unreadable" ~encode:Fun.id ~decode:(fun _ ->
          Error "unreadable")
    in
    {
      kind;
      handler = Errand.handle kind (fun _ (_ : string) -> Lwt.return_ok ());
    }
  in
  enqueue db raises 0 >>= fun a ->
  enqueue db raises_now 0 >>= fun b ->
  enqueue db gives_up 0 >>= fun c ->
  enqueue db snoozes 0 >>= fun d ->
  enqueue db unreadable "x" >>= fun e ->
  drain db
    [
      raises.handler;
      raises_now.handler;
      gives_up.handler;
      snoozes.handler;
      unreadable.handler;
    ]
  >>= fun _ ->
  let is id expected what =
    job db (Option.get id) >|= fun j ->
    Alcotest.(check (triple string int (option string)))
      what expected
      (j.state, j.attempt, j.last_error)
  in
  is a ("discarded", 1, Some {|Failure("boom")|}) "an exception is a failure"
  >>= fun () ->
  is b ("discarded", 1, Some "Not_found") "so is one raised at once"
  >>= fun () ->
  is c ("discarded", 1, Some "pointless") "discarded with attempts left"
  >>= fun () ->
  is d ("available", 0, None) "a snooze is not an attempt" >>= fun () ->
  is e
    ("discarded", 1, Some "its argument can't be read: unreadable")
    "an argument that can't be decoded"

let test_unknown_kind db =
  let known = number_job "known" (fun _ _ -> Lwt.return_ok ()) in
  let elsewhere = number ~backoff:(fun _ -> 3600.) "elsewhere" in
  let gone = number ~max_attempts:1 "gone" in
  enqueue_kind db elsewhere 0 >>= fun waiting ->
  enqueue_kind db gone 0 >>= fun lost ->
  drain db [ known.handler ] >>= fun _ ->
  (* Both are in the queue this worker takes from. *)
  job db (Option.get waiting) >>= fun j ->
  Alcotest.(check (triple string int (option string)))
    "left for a worker that has it, as a failed job is"
    ("available", 1, Some "no worker here handles this kind of job")
    (j.state, j.attempt, j.last_error);
  check_state db (Option.get lost) "discarded"
    "and discarded, where it is seen, once its attempts are used up"

let test_timeout db =
  let slow =
    number_job ~timeout:0.05 ~max_attempts:2 "slow" (fun (ctx : Errand.ctx) _ ->
        if ctx.attempt = 1 then Lwt_unix.sleep 30. >|= fun () -> Ok ()
        else Lwt.return_ok ())
  in
  enqueue db slow 0 >>= fun id ->
  drain db [ slow.handler ] >>= fun n ->
  Alcotest.(check int) "cut short, then run again" 2 n;
  job db (Option.get id) >>= fun j ->
  Alcotest.(check (pair string (option string)))
    "the timeout is its error"
    ("completed", Some "timed out after 0.05 seconds")
    (j.state, j.last_error);
  (* A job that can't be cancelled is not handed on while it still runs. *)
  let runs = ref 0 in
  let stubborn =
    number_job ~timeout:0.05 "stubborn" (fun _ _ ->
        incr runs;
        Lwt.no_cancel (Lwt_unix.sleep 0.3) >|= fun () -> Ok ())
  in
  enqueue db stubborn 0 >>= fun id ->
  drain db [ stubborn.handler ] >>= fun n ->
  Alcotest.(check (pair int int)) "run once, to its end" (1, 1) (n, !runs);
  job db (Option.get id) >|= fun j ->
  Alcotest.(check (pair string int))
    "and done, as it said" ("completed", 1) (j.state, j.attempt)

let test_at (db : Errand.db) =
  let ran = ref [] in
  let note =
    number_job "note" (fun _ n ->
        ran := n :: !ran;
        Lwt.return_ok ())
  in
  let now = Unix.gettimeofday () in
  enqueue ~at:(now -. 60.) db note 1 >>= fun _ ->
  enqueue ~at:(now +. 3600.) db note 2 >>= fun _ ->
  drain db [ note.handler ] >>= fun _ ->
  Alcotest.(check (list int)) "a time that has passed is due" [ 1 ] !ran;
  Lwt.catch
    (fun () ->
      db.use (fun c -> Errand.enqueue ~at:now ~delay:1. c note.kind 3)
      >|= fun _ -> "accepted")
    (function Invalid_argument m -> Lwt.return m | e -> Lwt.fail e)
  >|= Alcotest.(check string)
        "a time and a delay" "Errand.enqueue: both ~at and ~delay"

let test_many (db : Errand.db) =
  let words = text "words" in
  let seen = ref [] in
  let handler =
    Errand.handle words (fun _ w ->
        seen := w :: !seen;
        Lwt.return_ok ())
  in
  (* What an array written as text has to get right. *)
  let odd =
    [
      "";
      "plain";
      {|"quoted"|};
      {|back\slash|};
      "a,b";
      "{braces}";
      "two\nlines";
      "NULL";
      "  spaces  ";
      "naïve ☃";
    ]
  in
  let many = List.init 2500 string_of_int in
  ok_lwt (db.use (fun c -> Errand.enqueue_many c words (odd @ many)))
  >>= fun added ->
  Alcotest.(check int) "as many as were given" 2510 added;
  ok_lwt (db.use (fun c -> Errand.enqueue_many c words [])) >>= fun none ->
  Alcotest.(check int) "none of none" 0 none;
  drain db [ handler ] >|= fun ran ->
  Alcotest.(check int) "every one is run" 2510 ran;
  Alcotest.(check (list string))
    "each with its own argument"
    (List.sort compare (odd @ many))
    (List.sort compare !seen)

(* ---------- work done in the job's own transaction ---------- *)

let test_in_transaction (db : Errand.db) =
  exec db "DROP TABLE IF EXISTS errand_test_notes" >>= fun () ->
  exec db "CREATE TABLE errand_test_notes (n INT)" >>= fun () ->
  let insert =
    Caqti_request.Infix.(Caqti_type.int ->. Caqti_type.unit)
      "INSERT INTO errand_test_notes VALUES (?)"
  in
  let notes () =
    ok_lwt
      (db.use (fun (module C : CONN) ->
           C.collect_list
             (Caqti_request.Infix.(Caqti_type.unit ->* Caqti_type.int)
                "SELECT n FROM errand_test_notes ORDER BY n")
             ()))
  in
  let note = number ~max_attempts:2 "note" in
  let steal = ref false in
  let handler =
    Errand.handle_in_transaction note (fun ctx (module C : CONN) n ->
        let ( let* ) = Lwt_result.bind in
        let written =
          Lwt_result.map_error
            (fun e -> `Retry (Caqti_error.show e))
            (C.exec insert n)
        in
        let* () = written in
        if n = 1 then Lwt.return_ok ()
        else if n = 2 then Lwt.return_error (`Retry "not this time")
        else if n = 3 then failwith "boom"
        else if n = 4 && ctx.attempt = 1 then (
          (* Another worker takes the job while this one is at work. *)
          steal := true;
          Lwt_unix.sleep 0.3 >|= fun () -> Ok ())
        else Lwt.return_ok ())
  in
  enqueue_kind db note 1 >>= fun kept ->
  enqueue_kind db note 2 >>= fun retried ->
  enqueue_kind db note 3 >>= fun raised ->
  drain db [ handler ] >>= fun _ ->
  notes () >>= fun ns ->
  Alcotest.(check (list int)) "only the job that finished left its row" [ 1 ] ns;
  check_state db (Option.get kept) "completed" "and is done" >>= fun () ->
  check_state db (Option.get retried) "discarded" "a failure is undone"
  >>= fun () ->
  check_state db (Option.get raised) "discarded" "so is an exception"
  >>= fun () ->
  enqueue_kind db note 4 >>= fun stolen ->
  let stolen = Option.get stolen in
  let thief =
    wait_until "the job to start" (fun () -> Lwt.return !steal) >>= fun () ->
    exec db
      (Printf.sprintf
         "UPDATE errand_jobs SET locked_by = 'thief', locked_until = now() + \
          interval '1 hour' WHERE id = %d"
         stolen)
  in
  Lwt.both thief (Errand.drain ~queues:[ "default" ] db [ handler ])
  >>= fun ((), _) ->
  notes () >>= fun ns ->
  Alcotest.(check (list int))
    "a job given to another meanwhile leaves nothing" [ 1 ] ns;
  check_state db stolen "running" "and is the other worker's still"

(* ---------- workers ---------- *)

let completed db = jobs ~state:"completed" db >|= List.length

let test_worker db =
  let running = ref 0 and most = ref 0 and ran = Hashtbl.create 64 in
  let work =
    number_job "work" (fun _ n ->
        incr running;
        most := max !most !running;
        Hashtbl.replace ran n
          (1 + Option.value (Hashtbl.find_opt ran n) ~default:0);
        Lwt_unix.sleep 0.02 >|= fun () ->
        decr running;
        Ok ())
  in
  Lwt_list.iter_s (fun n -> enqueue db work n >|= ignore) (List.init 30 Fun.id)
  >>= fun () ->
  (* Two workers on one table, as two processes would be. *)
  let worker () =
    Errand.Worker.create
      ~queues:[ ("default", 3) ]
      ~poll:0.05 db [ work.handler ]
  in
  let a = worker () and b = worker () in
  let runs = Lwt.join [ Errand.Worker.run a; Errand.Worker.run b ] in
  wait_until "30 jobs completed" (fun () -> completed db >|= fun n -> n = 30)
  >>= fun () ->
  Lwt.join [ Errand.Worker.stop a; Errand.Worker.stop b ] >>= fun () ->
  runs >|= fun () ->
  Alcotest.(check int) "every job was run" 30 (Hashtbl.length ran);
  Alcotest.(check bool)
    "each by one worker, once" true
    (Hashtbl.fold (fun _ n all -> all && n = 1) ran true);
  Alcotest.(check bool)
    (Printf.sprintf "at most 3 at once in each (%d at the most)" !most)
    true
    (!most > 1 && !most <= 6)

let test_enqueued_while_running db =
  let done_ = ref 0 in
  let work =
    number_job "work" (fun _ _ ->
        incr done_;
        Lwt.return_ok ())
  in
  let w = Errand.Worker.create ~poll:0.05 db [ work.handler ] in
  let run = Errand.Worker.run w in
  Lwt_unix.sleep 0.1 >>= fun () ->
  enqueue db work 1 >>= fun _ ->
  wait_until "the job to be run" (fun () -> Lwt.return (!done_ = 1))
  >>= fun () ->
  Errand.Worker.stop w >>= fun () ->
  run >>= fun () ->
  (* Stopping twice is stopping once. *)
  Errand.Worker.stop w

let test_lost_worker db =
  let attempts = ref [] in
  let work =
    number_job "work" (fun (ctx : Errand.ctx) _ ->
        attempts := ctx.attempt :: !attempts;
        Lwt.return_ok ())
  in
  enqueue db work 1 >>= fun id ->
  (* Taken by a worker that then died: its lease has run out. *)
  exec db
    "UPDATE errand_jobs SET state = 'running', attempt = 1, locked_by = \
     'ghost', locked_until = now() - interval '1 second'"
  >>= fun () ->
  let w = Errand.Worker.create ~poll:0.05 ~lease:0.3 db [ work.handler ] in
  let run = Errand.Worker.run w in
  wait_until "the job to be run again" (fun () -> Lwt.return (!attempts <> []))
  >>= fun () ->
  Errand.Worker.stop w >>= fun () ->
  run >>= fun () ->
  Alcotest.(check (list int)) "as a second attempt" [ 2 ] !attempts;
  check_state db (Option.get id) "completed" "and done"

let test_lease_kept db =
  let ran = ref 0 in
  let long =
    number_job "long" (fun _ _ ->
        incr ran;
        (* Three times its lease. *)
        Lwt_unix.sleep 0.9 >|= fun () -> Ok ())
  in
  enqueue db long 1 >>= fun id ->
  let worker () =
    Errand.Worker.create ~poll:0.05 ~lease:0.3 db [ long.handler ]
  in
  let a = worker () and b = worker () in
  let runs = Lwt.join [ Errand.Worker.run a; Errand.Worker.run b ] in
  wait_until "the long job to finish" (fun () ->
      state db (Option.get id) >|= fun s -> s = "completed")
  >>= fun () ->
  Lwt.join [ Errand.Worker.stop a; Errand.Worker.stop b ] >>= fun () ->
  runs >|= fun () ->
  Alcotest.(check int) "a job that outlasts its lease isn't taken twice" 1 !ran

let test_lease_lost db =
  let state_of = ref "not started" in
  let long =
    number_job "long" (fun _ _ ->
        state_of := "running";
        Lwt.catch
          (fun () -> Lwt_unix.sleep 60. >|= fun () -> Ok ())
          (function
            | Lwt.Canceled ->
                state_of := "cancelled";
                Lwt.fail Lwt.Canceled
            | e -> Lwt.fail e))
  in
  enqueue db long 1 >>= fun id ->
  let w = Errand.Worker.create ~poll:0.05 ~lease:0.3 db [ long.handler ] in
  let run = Errand.Worker.run w in
  wait_until "the job to start" (fun () -> Lwt.return (!state_of = "running"))
  >>= fun () ->
  (* The database gives the job to another worker. *)
  exec db
    "UPDATE errand_jobs SET locked_by = 'thief', locked_until = now() + \
     interval '1 hour'"
  >>= fun () ->
  wait_until "the job to be cancelled here" (fun () ->
      Lwt.return (!state_of = "cancelled"))
  >>= fun () ->
  Errand.Worker.stop w >>= fun () ->
  run >>= fun () ->
  job db (Option.get id) >|= fun j ->
  Alcotest.(check (pair string int))
    "and left as the other worker has it" ("running", 1) (j.state, j.attempt)

let test_worker_schedule db =
  let tick = number_job "tick" (fun _ _ -> Lwt.return_ok ()) in
  let worker () =
    Errand.Worker.create ~poll:0.05 ~lease:0.3
      ~periodic:[ Errand.periodic ~name:"tick" ~cron:"* * * * *" tick.kind 0 ]
      db [ tick.handler ]
  in
  let a = worker () and b = worker () in
  let runs = Lwt.join [ Errand.Worker.run a; Errand.Worker.run b ] in
  wait_until "the schedule's job to be done" (fun () ->
      completed db >|= fun n -> n >= 1)
  >>= fun () ->
  Lwt_unix.sleep 0.5 >>= fun () ->
  Lwt.join [ Errand.Worker.stop a; Errand.Worker.stop b ] >>= fun () ->
  runs >>= fun () ->
  jobs db >|= fun all ->
  (* One for the minute the workers started in; a second if the next began. *)
  Alcotest.(check bool)
    (Printf.sprintf "once for a minute, from two workers (%d)" (List.length all))
    true
    (List.length all >= 1 && List.length all <= 2)

let test_shutdown db =
  let started = ref false in
  let endless =
    number_job "endless" (fun _ _ ->
        started := true;
        Lwt_unix.sleep 60. >|= fun () -> Ok ())
  in
  enqueue db endless 1 >>= fun id ->
  let w =
    Errand.Worker.create ~poll:0.05 ~shutdown_timeout:0.2 db [ endless.handler ]
  in
  let run = Errand.Worker.run w in
  wait_until "the job to start" (fun () -> Lwt.return !started) >>= fun () ->
  let before = Unix.gettimeofday () in
  Errand.Worker.stop w >>= fun () ->
  run >>= fun () ->
  Alcotest.(check bool)
    "stop doesn't wait for it for ever" true
    (Unix.gettimeofday () -. before < 5.);
  job db (Option.get id) >|= fun j ->
  Alcotest.(check (pair string int))
    "put back, the attempt not counted" ("available", 0) (j.state, j.attempt)

(* A job running longer than a lease while the worker is shutting down keeps
   its lease and is not rescued by another worker. *)
let test_shutdown_keeps_lease db =
  let started = ref false in
  let runs = ref 0 in
  let slow =
    number_job "slow" (fun _ _ ->
        incr runs;
        started := true;
        Lwt_unix.sleep 0.6 >|= fun () -> Ok ())
  in
  enqueue db slow 1 >>= fun id ->
  let w1 =
    Errand.Worker.create ~poll:0.05 ~lease:0.3 ~shutdown_timeout:2. db
      [ slow.handler ]
  in
  let w2 = Errand.Worker.create ~poll:0.05 ~lease:0.3 db [ slow.handler ] in
  let r1 = Errand.Worker.run w1 in
  wait_until "the job to start" (fun () -> Lwt.return !started) >>= fun () ->
  let r2 = Errand.Worker.run w2 in
  Errand.Worker.stop w1 >>= fun () ->
  r1 >>= fun () ->
  Errand.Worker.stop w2 >>= fun () ->
  r2 >>= fun () ->
  Alcotest.(check int) "ran once, not rescued during shutdown" 1 !runs;
  check_state db (Option.get id) "completed" "completed cleanly"

(* ---------- schedules ---------- *)

let test_schedule db =
  let noop = number_job "noop" (fun _ _ -> Lwt.return_ok ()) in
  let every = Errand.periodic ~name:"every" ~cron:"* * * * *" noop.kind 1 in
  let never = Errand.periodic ~name:"never" ~cron:"0 0 30 2 *" noop.kind 2 in
  let at = 1_700_000_000. in
  let count () = jobs db >|= List.length in
  (* Two workers reach the same minute, more than once each. *)
  Lwt.join
    (List.init 6 (fun i ->
         Errand.Private.enqueue_due db [ every; never ] (at +. float_of_int i)))
  >>= fun () ->
  count () >>= fun n ->
  Alcotest.(check int) "one job for the minute" 1 n;
  Errand.Private.enqueue_due db [ every; never ] (at +. 60.) >>= fun () ->
  count () >>= fun n ->
  Alcotest.(check int) "another for the next" 2 n;
  Errand.Private.enqueue_due db [ every; never ] at >>= fun () ->
  count () >|= Alcotest.(check int) "none for a minute already past" 2

(* ---------- looking after the table ---------- *)

(* The patterns in the README's "Jobs that lead to other jobs": a step that
   enqueues the next in its own transaction, and a join that enqueues a job
   once every part of a batch is done. *)
let test_chain (db : Errand.db) =
  let ( let* ) = Lwt_result.bind in
  let as_retry r =
    Lwt_result.map_error (fun e -> `Retry (Caqti_error.show e)) r
  in
  let ran = ref [] in
  let second = number "second" in
  let second_handler =
    Errand.handle second (fun _ n ->
        ran := n :: !ran;
        Lwt.return_ok ())
  in
  let first = number ~max_attempts:1 "first" in
  let first_handler =
    Errand.handle_in_transaction first (fun _ c n ->
        let* _ = as_retry (Errand.enqueue c second (n * 10)) in
        if n = 2 then Lwt.return_error (`Retry "after enqueuing")
        else Lwt.return_ok ())
  in
  enqueue_kind db first 1 >>= fun _ ->
  enqueue_kind db first 2 >>= fun _ ->
  drain db [ first_handler; second_handler ] >>= fun _ ->
  Alcotest.(check (list int))
    "the next step, once, and none from a step that failed" [ 10 ] !ran;
  (* A join: three parts, then one job when the last is done. *)
  exec db "DROP TABLE IF EXISTS errand_test_batches" >>= fun () ->
  exec db "CREATE TABLE errand_test_batches (id INT PRIMARY KEY, remaining INT)"
  >>= fun () ->
  exec db "INSERT INTO errand_test_batches VALUES (1, 3)" >>= fun () ->
  let finished = ref 0 in
  let summary = number "summary" in
  let summary_handler =
    Errand.handle summary (fun _ _ ->
        incr finished;
        Lwt.return_ok ())
  in
  let part = number "part" in
  let one_fewer =
    Caqti_request.Infix.(Caqti_type.int ->! Caqti_type.int)
      "UPDATE errand_test_batches SET remaining = remaining - 1 WHERE id = ? \
       RETURNING remaining"
  in
  let part_handler =
    Errand.handle_in_transaction part (fun _ (module C : CONN) _ ->
        let* remaining = as_retry (C.find one_fewer 1) in
        if remaining = 0 then
          let* _ = as_retry (Errand.enqueue (module C) summary 1) in
          Lwt.return_ok ()
        else Lwt.return_ok ())
  in
  ok_lwt (db.use (fun c -> Errand.enqueue_many c part [ 1; 2; 3 ])) >>= fun _ ->
  drain db [ part_handler; summary_handler ] >|= fun _ ->
  Alcotest.(check int) "the join ran once, after the last part" 1 !finished

(* ---------- workflows ---------- *)

(* Each task of a workflow, by name, with its state. *)
let tasks (db : Errand.db) w =
  ok_lwt
    (db.use (fun (module C : CONN) ->
         C.collect_list
           (Caqti_request.Infix.(Caqti_type.(string ->* t2 string string))
              "SELECT task, state FROM errand_jobs WHERE workflow_id = ? ORDER \
               BY task")
           (Errand.Workflow.id w)))

let task_id (db : Errand.db) w name =
  ok_lwt
    (db.use (fun (module C : CONN) ->
         C.find
           (Caqti_request.Infix.(Caqti_type.(t2 string string ->! int))
              "SELECT id FROM errand_jobs WHERE workflow_id = ? AND task = ?")
           (Errand.Workflow.id w, name)))

let states = Alcotest.(list (pair string string))

(* fetch, then resize and scan, then publish: the order they ran in, and
   [scan] fails while [scan_fails] is set. *)
let diamond () =
  let ran = ref [] and scan_fails = ref false in
  let step name =
    let kind = text name in
    ( kind,
      Errand.handle kind (fun _ _ ->
          if name = "scan" && !scan_fails then
            Lwt.return_error (`Discard "virus")
          else (
            ran := name :: !ran;
            Lwt.return_ok ())) )
  in
  let fetch, h1 = step "fetch"
  and resize, h2 = step "resize"
  and scan, h3 = step "scan"
  and publish, h4 = step "publish" in
  let w = Errand.Workflow.create () in
  let f = Errand.Workflow.add w "fetch" fetch "x" in
  let r = Errand.Workflow.add w "resize" ~after:[ f ] resize "x" in
  let s = Errand.Workflow.add w "scan" ~after:[ f ] scan "x" in
  let _ = Errand.Workflow.add w "publish" ~after:[ r; s ] publish "x" in
  (w, [ h1; h2; h3; h4 ], ran, scan_fails)

let test_workflow (db : Errand.db) =
  let w, handlers, ran, _ = diamond () in
  ok_lwt (db.use (fun c -> Errand.Workflow.enqueue c w)) >>= fun added ->
  Alcotest.(check int) "four tasks" 4 added;
  tasks db w >>= fun t ->
  Alcotest.check states "only the first is due"
    [
      ("fetch", "available");
      ("publish", "pending");
      ("resize", "pending");
      ("scan", "pending");
    ]
    t;
  drain db handlers >>= fun n ->
  Alcotest.(check int) "all four ran" 4 n;
  let order = List.rev !ran in
  Alcotest.(check string) "fetch first" "fetch" (List.hd order);
  Alcotest.(check string) "publish last" "publish" (List.nth order 3);
  tasks db w >|= fun t ->
  Alcotest.(check bool)
    "all completed" true
    (List.for_all (fun (_, s) -> s = "completed") t)

let test_workflow_failure (db : Errand.db) =
  let w, handlers, ran, scan_fails = diamond () in
  scan_fails := true;
  ok_lwt (db.use (fun c -> Errand.Workflow.enqueue c w)) >>= fun _ ->
  drain db handlers >>= fun _ ->
  tasks db w >>= fun t ->
  Alcotest.check states "what waits for a discarded task is cancelled"
    [
      ("fetch", "completed");
      ("publish", "cancelled");
      ("resize", "completed");
      ("scan", "discarded");
    ]
    t;
  task_id db w "publish" >>= fun publish ->
  ok_lwt (db.use (fun c -> Errand.Admin.get c publish)) >>= fun d ->
  let d = Option.get d in
  Alcotest.(check (pair (option string) (option string)))
    "and says why"
    (Some "scan", Some "scan was discarded")
    (d.blocked_by, d.info.last_error);
  Alcotest.(check (list string)) "what it waits for" [ "resize"; "scan" ] d.deps;
  (* Retrying scan brings publish back; it runs once scan is done. *)
  scan_fails := false;
  task_id db w "scan" >>= fun scan ->
  ok_lwt (db.use (fun c -> Errand.Admin.retry c scan)) >>= fun retried ->
  Alcotest.(check bool) "retried" true retried;
  tasks db w >>= fun t ->
  Alcotest.(check (option string))
    "publish waits again" (Some "pending")
    (List.assoc_opt "publish" t);
  ran := [];
  drain db handlers >>= fun _ ->
  Alcotest.(check (list string))
    "then scan, then publish" [ "scan"; "publish" ] (List.rev !ran);
  (* Cancelling a waiting task cancels what waits for it, and so on down. *)
  let a = text "a" and b = text "b" and c = text "c" in
  let w = Errand.Workflow.create () in
  let ta = Errand.Workflow.add w "a" a "" in
  let tb = Errand.Workflow.add w "b" ~after:[ ta ] b "" in
  let _ = Errand.Workflow.add w "c" ~after:[ tb ] c "" in
  ok_lwt (db.use (fun c -> Errand.Workflow.enqueue c w)) >>= fun _ ->
  task_id db w "b" >>= fun b_id ->
  ok_lwt (db.use (fun c -> Errand.Admin.cancel c b_id)) >>= fun cancelled ->
  Alcotest.(check bool) "a pending task can be cancelled" true cancelled;
  tasks db w >>= fun t ->
  Alcotest.check states "and so is what waits for it"
    [ ("a", "available"); ("b", "cancelled"); ("c", "cancelled") ]
    t;
  (* Retrying b: it waits for a again, and c waits for b. *)
  ok_lwt (db.use (fun c -> Errand.Admin.retry c b_id)) >>= fun _ ->
  tasks db w >|= fun t ->
  Alcotest.check states "retried while a isn't done"
    [ ("a", "available"); ("b", "pending"); ("c", "pending") ]
    t

(* The last tasks a join waits for, completing at once in their own
   transactions: it must still be made due, once. *)
let test_workflow_concurrent (db : Errand.db) =
  let parts = 30 in
  let joined = ref 0 in
  let part = text "part" and join = text "join" in
  let handlers =
    [
      Errand.handle part (fun _ _ ->
          Lwt_unix.sleep (Random.float 0.02) >|= fun () -> Ok ());
      Errand.handle join (fun _ _ ->
          incr joined;
          Lwt.return_ok ());
    ]
  in
  let w = Errand.Workflow.create () in
  let ps =
    List.init parts (fun i ->
        Errand.Workflow.add w (Printf.sprintf "part %02d" i) part "")
  in
  let _ = Errand.Workflow.add w "join" ~after:ps join "" in
  ok_lwt (db.use (fun c -> Errand.Workflow.enqueue c w)) >>= fun _ ->
  let worker () =
    Errand.Worker.create ~queues:[ ("default", 10) ] ~poll:0.05 db handlers
  in
  let a = worker () and b = worker () in
  let runs = Lwt.join [ Errand.Worker.run a; Errand.Worker.run b ] in
  wait_until "the join ran" (fun () -> Lwt.return (!joined > 0)) >>= fun () ->
  Lwt_unix.sleep 0.3 >>= fun () ->
  Lwt.join [ Errand.Worker.stop a; Errand.Worker.stop b ] >>= fun () ->
  runs >|= fun () -> Alcotest.(check int) "the join ran once" 1 !joined

let test_workflow_rules (db : Errand.db) =
  let k = text "k" in
  let w = Errand.Workflow.create ~id:"nightly-2026-11-21" () in
  let a = Errand.Workflow.add w "a" k "" in
  Alcotest.check_raises "two tasks of one name"
    (Invalid_argument "Errand.Workflow.add: two tasks named a") (fun () ->
      ignore (Errand.Workflow.add w "a" k ""));
  let other = Errand.Workflow.create () in
  Alcotest.check_raises "a task of another workflow"
    (Invalid_argument
       "Errand.Workflow.add: b waits for a, a task of another workflow")
    (fun () -> ignore (Errand.Workflow.add other "b" ~after:[ a ] k ""));
  ok_lwt (db.use (fun c -> Errand.Workflow.enqueue c w)) >>= fun _ ->
  db.use (fun c -> Errand.Workflow.enqueue c w) >>= fun again ->
  Alcotest.(check bool)
    "an id in the table already" true (Result.is_error again);
  ok_lwt
    (db.use (fun c -> Errand.Workflow.enqueue c (Errand.Workflow.create ())))
  >>= fun none ->
  Alcotest.(check int) "an empty workflow adds nothing" 0 none;
  (* The schema runs again on a table that has workflows. *)
  ok_lwt (db.use Errand.install) >>= fun () ->
  tasks db w >|= fun t ->
  Alcotest.check states "still there" [ ("a", "available") ] t

(* A kind whose handler does what [f] says for each argument, and a log of
   what ran. *)
let scripted name f =
  let ran = ref [] in
  let kind = text name in
  ( kind,
    Errand.handle kind (fun ctx arg ->
        ran := arg :: !ran;
        f ctx arg),
    ran )

let ok_unit _ _ = Lwt.return_ok ()
let on db f = ok_lwt (db.Errand.use f)

let test_workflow_ignore (db : Errand.db) =
  let k, ran_ok, _ = scripted "k" ok_unit in
  let bad, ran_bad, _ =
    scripted "bad" (fun _ _ -> Lwt.return_error (`Discard "no"))
  in
  ignore ran_bad;
  (* Ignored by the workflow: c runs. Overridden by d, back to nothing: d is
     cancelled. *)
  let w = Errand.Workflow.create ~ignore:[ `Discarded ] () in
  let a = Errand.Workflow.add w "a" bad "a" in
  let b = Errand.Workflow.add w "b" k "b" in
  let _ = Errand.Workflow.add w "c" ~after:[ a; b ] k "c" in
  let _ = Errand.Workflow.add w "d" ~after:[ a ] ~ignore:[] k "d" in
  on db (fun c -> Errand.Workflow.enqueue c w) >>= fun _ ->
  drain db [ ran_ok; ran_bad ] >>= fun _ ->
  tasks db w >>= fun t ->
  Alcotest.check states "a discarded task, ignored or not"
    [
      ("a", "discarded");
      ("b", "completed");
      ("c", "completed");
      ("d", "cancelled");
    ]
    t;
  (* A task deleted from the table: a failure, unless ignored. *)
  let w = Errand.Workflow.create () in
  let gone = Errand.Workflow.add w "gone" k "" in
  let _ = Errand.Workflow.add w "strict" ~after:[ gone ] k "" in
  let _ =
    Errand.Workflow.add w "lenient" ~after:[ gone ] ~ignore:[ `Deleted ] k ""
  in
  on db (fun c -> Errand.Workflow.enqueue c w) >>= fun _ ->
  exec db
    (Printf.sprintf
       "DELETE FROM errand_jobs WHERE workflow_id = '%s' AND task = 'gone'"
       (Errand.Workflow.id w))
  >>= fun () ->
  tasks db w >>= fun t ->
  Alcotest.check states "after a deletion"
    [ ("lenient", "available"); ("strict", "cancelled") ]
    t;
  task_id db w "strict" >>= fun strict ->
  on db (fun c -> Errand.Admin.get c strict) >|= fun d ->
  Alcotest.(check (option string))
    "says so" (Some "gone was deleted") (Option.get d).info.last_error

let test_workflow_cancel_retry (db : Errand.db) =
  let fails = ref true in
  let k, h, _ = scripted "k" ok_unit in
  let flaky, hf, _ =
    scripted "flaky" (fun _ _ ->
        if !fails then Lwt.return_error (`Discard "flaked")
        else Lwt.return_ok ())
  in
  let handlers = [ h; hf ] in
  (* a, then flaky b, then c; and d beside them. *)
  let w = Errand.Workflow.create ~name:"nightly" () in
  let a = Errand.Workflow.add w "a" k "" in
  let b = Errand.Workflow.add w "b" ~after:[ a ] flaky "" in
  let _ = Errand.Workflow.add w "c" ~after:[ b ] k "" in
  let _ = Errand.Workflow.add w "d" k "" in
  let id = Errand.Workflow.id w in
  on db (fun c -> Errand.Workflow.enqueue c w) >>= fun _ ->
  on db (fun c -> Errand.Workflow.retry c id) >>= fun early ->
  Alcotest.(check bool) "not while it runs" true (early = `Still_running);
  on db (fun c -> Errand.Workflow.retry c "no-such") >>= fun none ->
  Alcotest.(check bool) "no such workflow" true (none = `No_such_workflow);
  drain db handlers >>= fun _ ->
  tasks db w >>= fun t ->
  Alcotest.check states "b failed, so c was cancelled"
    [
      ("a", "completed");
      ("b", "discarded");
      ("c", "cancelled");
      ("d", "completed");
    ]
    t;
  (* Failed: b and c again, with b's history unless reset. *)
  fails := false;
  on db (fun c -> Errand.Workflow.retry ~mode:`Failed c id) >>= fun r ->
  Alcotest.(check bool) "two retried" true (r = `Retried 2);
  tasks db w >>= fun t ->
  Alcotest.check states "b due, c waiting for it"
    [
      ("a", "completed");
      ("b", "available");
      ("c", "pending");
      ("d", "completed");
    ]
    t;
  task_id db w "b" >>= fun b_id ->
  on db (fun c -> Errand.Admin.get c b_id) >>= fun d ->
  Alcotest.(check (list string))
    "b's errors kept" [ "flaked" ]
    (List.map (fun (f : Errand.Admin.failure) -> f.error) (Option.get d).errors);
  drain db handlers >>= fun _ ->
  tasks db w >>= fun t ->
  Alcotest.(check bool)
    "then all done" true
    (List.for_all (fun (_, s) -> s = "completed") t);
  (* Failed and downstream, when nothing failed: nothing. All: everything,
     history reset. *)
  on db (fun c -> Errand.Workflow.retry ~mode:`Failed_and_downstream c id)
  >>= fun r ->
  Alcotest.(check bool) "nothing failed" true (r = `Retried 0);
  on db (fun c -> Errand.Workflow.retry ~reset_history:true c id) >>= fun r ->
  Alcotest.(check bool) "all four" true (r = `Retried 4);
  tasks db w >>= fun t ->
  Alcotest.check states "first tasks due, the rest waiting"
    [
      ("a", "available"); ("b", "pending"); ("c", "pending"); ("d", "available");
    ]
    t;
  on db (fun c -> Errand.Workflow.load c id) >>= fun info ->
  let info = Option.get info in
  Alcotest.(check (pair (option string) int))
    "its name, and three runs" (Some "nightly", 3) (info.name, info.attempt);
  Alcotest.(check bool)
    "history reset" true
    (List.for_all
       (fun (t : Errand.Workflow.task_info) -> t.last_error = None)
       info.tasks);
  (* Failed and downstream: a downstream task that completed runs again. *)
  fails := true;
  drain db handlers >>= fun _ ->
  fails := false;
  exec db
    (Printf.sprintf
       "UPDATE errand_jobs SET state = 'completed' WHERE workflow_id = '%s' \
        AND task = 'c'"
       id)
  >>= fun () ->
  on db (fun c -> Errand.Workflow.retry ~mode:`Failed_and_downstream c id)
  >>= fun r ->
  Alcotest.(check bool) "b and c" true (r = `Retried 2);
  (* Cancel: what is waiting or due; a running task is left. *)
  drain db handlers >>= fun _ ->
  let w2 = Errand.Workflow.create () in
  let x = Errand.Workflow.add w2 "x" k "" in
  let _ = Errand.Workflow.add w2 "y" ~after:[ x ] k "" in
  let _ = Errand.Workflow.add w2 "z" k "" in
  on db (fun c -> Errand.Workflow.enqueue c w2) >>= fun _ ->
  exec db
    (Printf.sprintf
       "UPDATE errand_jobs SET state = 'running' WHERE workflow_id = '%s' AND \
        task = 'z'"
       (Errand.Workflow.id w2))
  >>= fun () ->
  on db (fun c -> Errand.Workflow.cancel c (Errand.Workflow.id w2)) >>= fun n ->
  Alcotest.(check int) "two cancelled" 2 n;
  tasks db w2 >|= fun t ->
  Alcotest.check states "the running one left"
    [ ("x", "cancelled"); ("y", "cancelled"); ("z", "running") ]
    t

let test_workflow_extend (db : Errand.db) =
  let k, h, ran = scripted "k" ok_unit in
  let bad, hb, _ =
    scripted "bad" (fun _ _ -> Lwt.return_error (`Discard "no"))
  in
  (* From outside: new tasks after done, failed and unfinished ones. *)
  let w = Errand.Workflow.create () in
  let _ = Errand.Workflow.add w "done" k "" in
  let _ = Errand.Workflow.add w "failed" bad "" in
  let id = Errand.Workflow.id w in
  on db (fun c -> Errand.Workflow.enqueue c w) >>= fun _ ->
  drain db [ h; hb ] >>= fun _ ->
  on db (fun c -> Errand.Workflow.extend c id) >>= fun more ->
  let more = Option.get more in
  let find n = Option.get (Errand.Workflow.find more n) in
  Alcotest.check_raises "its tasks' names are taken"
    (Invalid_argument "Errand.Workflow.add: two tasks named done") (fun () ->
      ignore (Errand.Workflow.add more "done" k ""));
  let later = Errand.Workflow.add more "later" k "" in
  let _ = Errand.Workflow.add more "after done" ~after:[ find "done" ] k "" in
  let _ =
    Errand.Workflow.add more "after failed" ~after:[ find "failed" ] k ""
  in
  let _ = Errand.Workflow.add more "after later" ~after:[ later ] k "" in
  on db (fun c -> Errand.Workflow.enqueue c more) >>= fun n ->
  Alcotest.(check int) "four added" 4 n;
  tasks db w >>= fun t ->
  Alcotest.check states "each as what it waits for is"
    [
      ("after done", "available");
      ("after failed", "cancelled");
      ("after later", "pending");
      ("done", "completed");
      ("failed", "discarded");
      ("later", "available");
    ]
    t;
  on db (fun c -> Errand.Workflow.extend c "no-such") >>= fun none ->
  Alcotest.(check bool) "no such workflow" true (none = None);
  (* From a task, in its transaction: a plan that adds three parts and a
     merge; one that fails adds nothing. *)
  ran := [];
  let part = text "part" and merge = text "merge" in
  let merged = ref 0 in
  let plan = text "plan" in
  let plan_handler =
    Errand.handle_in_transaction plan (fun ctx c arg ->
        let ( let* ) = Lwt_result.bind in
        let as_retry r =
          Lwt_result.map_error (fun e -> `Retry (Caqti_error.show e)) r
        in
        let* w = as_retry (Errand.Workflow.of_job c ctx.id) in
        let w = Option.get w in
        let me = Option.get (Errand.Workflow.find w "plan") in
        let parts =
          List.init 3 (fun i ->
              Errand.Workflow.add w
                (Printf.sprintf "part %d" i)
                ~after:[ me ] part "")
        in
        let _ = Errand.Workflow.add w "merge" ~after:parts merge "" in
        let* _ = as_retry (Errand.Workflow.enqueue c w) in
        if arg = "fail" then Lwt.return_error (`Discard "after adding")
        else Lwt.return_ok ())
  in
  let handlers =
    [
      plan_handler;
      Errand.handle part (fun _ _ -> Lwt.return_ok ());
      Errand.handle merge (fun _ _ ->
          incr merged;
          Lwt.return_ok ());
    ]
  in
  let good = Errand.Workflow.create ()
  and failing = Errand.Workflow.create () in
  let _ = Errand.Workflow.add good "plan" plan "ok" in
  let _ = Errand.Workflow.add failing "plan" plan "fail" in
  on db (fun c -> Errand.Workflow.enqueue c good) >>= fun _ ->
  on db (fun c -> Errand.Workflow.enqueue c failing) >>= fun _ ->
  drain db handlers >>= fun _ ->
  Alcotest.(check int) "the merge ran once" 1 !merged;
  tasks db good >>= fun t ->
  Alcotest.(check int) "plan, three parts and a merge" 5 (List.length t);
  tasks db failing >|= fun t ->
  Alcotest.check states "a plan that failed added nothing"
    [ ("plan", "discarded") ]
    t

let test_workflow_conditions (db : Errand.db) =
  let out = text "out" and k, handle_k, _ = scripted "k" ok_unit in
  let handlers =
    [
      handle_k;
      Errand.handle out (fun ctx arg ->
          Errand.Workflow.set_output ctx arg;
          Lwt.return_ok ());
    ]
  in
  let w = Errand.Workflow.create () in
  let score =
    Errand.Workflow.add w "score" out {|{"risk": 90, "tags": ["new"]}|}
  in
  let words = Errand.Workflow.add w "words" out "hello world" in
  let review =
    Errand.Workflow.add w "review" ~after:[ score ]
      ~condition:
        {|deps.score.output.risk > 80 && "new" in deps.score.output.tags|}
      k ""
  in
  let approve =
    Errand.Workflow.add w "approve" ~after:[ score ]
      ~condition:"deps.score.output.risk <= 80" k ""
  in
  let _ = Errand.Workflow.add w "after approve" ~after:[ approve ] k "" in
  let _ =
    Errand.Workflow.add w "notify" ~after:[ review; approve ]
      ~ignore:[ `Cancelled ]
      ~condition:
        {|deps.review.state == "completed" && deps.approve.state == "cancelled"|}
      k ""
  in
  let _ =
    Errand.Workflow.add w "greet" ~after:[ words ]
      ~condition:{|deps.words.output.startsWith("hello")|} k ""
  in
  let _ =
    Errand.Workflow.add w "broken" ~after:[ score ]
      ~condition:"deps.score.output.missing" k ""
  in
  let _ =
    Errand.Workflow.add w "not a bool" ~after:[ score ]
      ~condition:"deps.score.output.risk" k ""
  in
  Alcotest.(check bool)
    "a condition that isn't CEL" true
    (match Errand.Workflow.add w "bad" ~condition:"deps.(" k "" with
    | _ -> false
    | exception Invalid_argument _ -> true);
  on db (fun c -> Errand.Workflow.enqueue c w) >>= fun _ ->
  drain db handlers >>= fun _ ->
  tasks db w >>= fun t ->
  Alcotest.check states "run or skipped by their conditions"
    [
      ("after approve", "cancelled");
      ("approve", "cancelled");
      ("broken", "discarded");
      ("greet", "completed");
      ("not a bool", "discarded");
      ("notify", "completed");
      ("review", "completed");
      ("score", "completed");
      ("words", "completed");
    ]
    t;
  on db (fun c -> Errand.Workflow.load c (Errand.Workflow.id w)) >|= fun info ->
  let task name =
    List.find
      (fun (t : Errand.Workflow.task_info) -> t.task = name)
      (Option.get info).tasks
  in
  Alcotest.(check (option string))
    "why it was skipped"
    (Some "skipped: its condition is false: deps.score.output.risk <= 80")
    (task "approve").last_error;
  Alcotest.(check (option string))
    "the condition, stored" (Some "deps.score.output.risk <= 80")
    (task "approve").condition;
  Alcotest.(check (option string))
    "cancelled after a skipped task" (Some "approve")
    (task "after approve").blocked_by;
  let starts_with prefix s =
    String.length s >= String.length prefix
    && String.sub s 0 (String.length prefix) = prefix
  in
  Alcotest.(check bool)
    "a condition that fails says where" true
    (starts_with "its condition: 1:19: no such key: 'missing'"
       (Option.value (task "broken").last_error ~default:""));
  Alcotest.(check (option string))
    "a condition that isn't a bool"
    (Some "its condition gave int, not a bool: deps.score.output.risk")
    (task "not a bool").last_error

type risk = { risk : int; tags : string list }

let risk_to_yojson r : Yojson.Safe.t =
  `Assoc
    [
      ("risk", `Int r.risk);
      ("tags", `List (List.map (fun t -> `String t) r.tags));
    ]

let risk_of_yojson : Yojson.Safe.t -> (risk, string) result = function
  | `Assoc [ ("risk", `Int risk); ("tags", `List tags) ] ->
      Ok
        {
          risk;
          tags =
            List.filter_map (function `String t -> Some t | _ -> None) tags;
        }
  | _ -> Error "not a risk"

let test_workflow_typed_outputs (db : Errand.db) =
  let module O = Errand.Workflow.Output in
  let score_out = O.yojson risk_to_yojson risk_of_yojson in
  let ( let* ) = Lwt_result.bind in
  let seen = ref [] in
  let score = text "score"
  and junk = text "junk"
  and read = text "read"
  and read_tx = text "read in a transaction"
  and k = text "k" in
  let handlers =
    [
      Errand.handle score (fun ctx _ ->
          O.set ctx score_out { risk = 90; tags = [ "new" ] };
          Lwt.return_ok ());
      Errand.handle junk (fun ctx _ ->
          O.set ctx O.string "not json";
          Lwt.return_ok ());
      Errand.handle read (fun ctx name ->
          let* r = O.get db ctx score_out name in
          seen := (name, r) :: !seen;
          Lwt.return_ok ());
      Errand.handle_in_transaction read_tx (fun ctx c name ->
          let* r = O.get_in c ctx score_out name in
          let* j = O.get_in c ctx O.json name in
          seen := ("in a transaction", r) :: !seen;
          Alcotest.(check (option string))
            "as plain JSON" (Some {|{"risk":90,"tags":["new"]}|})
            (Option.map Yojson.Safe.to_string j);
          Lwt.return_ok ());
      Errand.handle k (fun _ _ -> Lwt.return_ok ());
    ]
  in
  let w = Errand.Workflow.create () in
  let s = Errand.Workflow.add w "score" score "" in
  let j = Errand.Workflow.add w "junk" junk "" in
  let _ = Errand.Workflow.add w "read" ~after:[ s ] read "score" in
  let _ = Errand.Workflow.add w "read none" ~after:[ s ] read "nothing" in
  let _ = Errand.Workflow.add w "read junk" ~after:[ j ] read "junk" in
  let _ = Errand.Workflow.add w "tx" ~after:[ s ] read_tx "score" in
  let _ =
    Errand.Workflow.add w "risky" ~after:[ s ]
      ~condition:
        {|deps.score.output.risk > 80 && "new" in deps.score.output.tags|}
      k ""
  in
  on db (fun c -> Errand.Workflow.enqueue c w) >>= fun _ ->
  drain db handlers >>= fun _ ->
  Alcotest.(check (list (pair string (option (pair int (list string))))))
    "decoded where read"
    [
      ("in a transaction", Some (90, [ "new" ]));
      ("nothing", None);
      ("score", Some (90, [ "new" ]));
    ]
    (List.sort compare
       (List.map
          (fun (n, r) -> (n, Option.map (fun r -> (r.risk, r.tags)) r))
          !seen));
  tasks db w >>= fun t ->
  Alcotest.check states "read by a condition too"
    [
      ("junk", "completed");
      ("read", "completed");
      ("read junk", "discarded");
      ("read none", "completed");
      ("risky", "completed");
      ("score", "completed");
      ("tx", "completed");
    ]
    t;
  on db (fun c -> Errand.Workflow.load c (Errand.Workflow.id w)) >|= fun info ->
  let read_junk =
    List.find
      (fun (t : Errand.Workflow.task_info) -> t.task = "read junk")
      (Option.get info).tasks
  in
  Alcotest.(check bool)
    "an output that can't be decoded" true
    (match read_junk.last_error with
    | Some e ->
        String.length e > 30
        && String.sub e 0 30 = "the output of junk can't be re"
    | None -> false)

let test_workflow_outputs (db : Errand.db) =
  let seen = ref [] in
  let count = text "count" and sum = text "sum" and report = text "report" in
  let handlers =
    [
      Errand.handle count (fun ctx arg ->
          Errand.Workflow.set_output ctx (string_of_int (String.length arg));
          Lwt.return_ok ());
      Errand.handle_in_transaction sum (fun ctx c _ ->
          let ( let* ) = Lwt_result.bind in
          let as_retry r =
            Lwt_result.map_error (fun e -> `Retry (Caqti_error.show e)) r
          in
          let* a = as_retry (Errand.Workflow.output c ~job:ctx.id "words") in
          let* b = as_retry (Errand.Workflow.output c ~job:ctx.id "letters") in
          let total =
            int_of_string (Option.get a) + int_of_string (Option.get b)
          in
          Errand.Workflow.set_output ctx (string_of_int total);
          Lwt.return_ok ());
      Errand.handle report (fun ctx _ ->
          ok_lwt
            (db.use (fun c -> Errand.Workflow.deps ~recursive:true c ctx.id))
          >|= fun ds ->
          seen :=
            List.map
              (fun (d : Errand.Workflow.task_info) ->
                (d.task, Option.value d.output ~default:"-"))
              ds;
          Ok ());
    ]
  in
  let w = Errand.Workflow.create () in
  let a = Errand.Workflow.add w "words" count "four" in
  let b = Errand.Workflow.add w "letters" count "seventeen" in
  let s = Errand.Workflow.add w "sum" ~after:[ a; b ] sum "" in
  let _ = Errand.Workflow.add w "report" ~after:[ s ] report "" in
  on db (fun c -> Errand.Workflow.enqueue c w) >>= fun _ ->
  drain db handlers >>= fun _ ->
  Alcotest.(check (list (pair string string)))
    "every task before it, with its output"
    [ ("words", "4"); ("letters", "9"); ("sum", "13") ]
    !seen;
  on db (fun c -> Errand.Workflow.load c (Errand.Workflow.id w)) >>= fun info ->
  let report_task =
    List.find
      (fun (t : Errand.Workflow.task_info) -> t.task = "report")
      (Option.get info).tasks
  in
  Alcotest.(check (option string)) "none recorded" None report_task.output;
  on db (Errand.Workflow.list ~limit:5) >|= fun l ->
  let mine =
    List.find
      (fun (s : Errand.Workflow.summary) -> s.id = Errand.Workflow.id w)
      l
  in
  Alcotest.(check (list (pair string int)))
    "listed, with its tasks by state"
    [ ("completed", 4) ]
    mine.counts

(* Workflows are deleted whole, when every task is done. *)
let test_workflow_retention (db : Errand.db) =
  let k, h, _ = scripted "k" ok_unit in
  let bad, hb, _ =
    scripted "bad" (fun _ _ -> Lwt.return_error (`Discard "no"))
  in
  let workflow tasks =
    let w = Errand.Workflow.create () in
    List.iter (fun (n, kind) -> ignore (Errand.Workflow.add w n kind "")) tasks;
    on db (fun c -> Errand.Workflow.enqueue c w) >|= fun _ -> w
  in
  workflow [ ("a", k); ("b", k) ] >>= fun finished ->
  workflow [ ("a", bad) ] >>= fun kept_failed ->
  drain db [ h; hb ] >>= fun _ ->
  (* One still running: its old completed task must not go. *)
  let w = Errand.Workflow.create () in
  let first = Errand.Workflow.add w "first" k "" in
  let _ = Errand.Workflow.add w "second" ~after:[ first ] k "" in
  on db (fun c -> Errand.Workflow.enqueue c w) >>= fun _ ->
  exec db
    (Printf.sprintf
       "UPDATE errand_jobs SET state = 'completed' WHERE workflow_id = '%s' \
        AND task = 'first'"
       (Errand.Workflow.id w))
  >>= fun () ->
  exec db "UPDATE errand_jobs SET finished_at = now() - interval '1 day'"
  >>= fun () ->
  let worker = Errand.Worker.create ~retention:3600. ~poll:0.05 db [ h ] in
  let run = Errand.Worker.run worker in
  wait_until "the finished workflow to go" (fun () ->
      on db (fun c -> Errand.Workflow.load c (Errand.Workflow.id finished))
      >|= Option.is_none)
  >>= fun () ->
  Errand.Worker.stop worker >>= fun () ->
  run >>= fun () ->
  tasks db finished >>= fun t ->
  Alcotest.check states "its tasks with it" [] t;
  tasks db kept_failed >>= fun t ->
  Alcotest.check states "one with a discarded task stays"
    [ ("a", "discarded") ]
    t;
  tasks db w >|= fun t ->
  Alcotest.check states "one not finished keeps its old task, and ran on"
    [ ("first", "completed"); ("second", "completed") ]
    t

let test_admin (db : Errand.db) =
  let fails =
    number_job ~max_attempts:1 "fails" (fun _ _ ->
        Lwt.return_error (`Retry "no"))
  in
  let mail = number_job ~queue:"mail" "mail" (fun _ _ -> Lwt.return_ok ()) in
  enqueue db fails 1 >>= fun failed ->
  enqueue ~delay:3600. db mail 1 >>= fun waiting ->
  enqueue db mail 2 >>= fun _ ->
  drain db [ fails.handler; mail.handler ] >>= fun _ ->
  let on f = ok_lwt (db.use f) in
  on Errand.Admin.counts >>= fun counts ->
  Alcotest.(check (list (triple string string int)))
    "by queue and state"
    [
      ("default", "discarded", 1);
      ("mail", "available", 1);
      ("mail", "completed", 1);
    ]
    counts;
  let failed = Option.get failed and waiting = Option.get waiting in
  on (fun c -> Errand.Admin.cancel c waiting) >>= fun cancelled ->
  on (fun c -> Errand.Admin.cancel c waiting) >>= fun again ->
  Alcotest.(check (pair bool bool))
    "cancel, once" (true, false) (cancelled, again);
  check_state db waiting "cancelled" "cancelled" >>= fun () ->
  on (fun c -> Errand.Admin.retry c failed) >>= fun retried ->
  on (fun c -> Errand.Admin.retry c 999_999) >>= fun missing ->
  Alcotest.(check (pair bool bool))
    "retry a discarded job" (true, false) (retried, missing);
  job db failed >>= fun j ->
  Alcotest.(check (pair string int))
    "due again, its attempts given back" ("available", 0) (j.state, j.attempt);
  on (fun c -> Errand.Admin.get c failed) >>= fun d ->
  let d = Option.get d in
  Alcotest.(check (triple string string (list string)))
    "one job, with its argument and errors" ("fails", "1", [ "no" ])
    ( d.info.kind,
      d.args,
      List.map (fun (f : Errand.Admin.failure) -> f.error) d.errors );
  (match d.errors with
  | [ { at = Some at; attempt = 1; _ } ] ->
      Alcotest.(check bool)
        "the error's time, by the database's clock" true
        (Float.abs (at -. Unix.gettimeofday ()) < 60.)
  | _ -> Alcotest.fail "one error, at attempt 1, with its time");
  Alcotest.(check bool) "retried: not finished" true (d.finished_at = None);
  on (fun c -> Errand.Admin.get c 999_999) >|= fun missing ->
  Alcotest.(check bool) "no such job" true (missing = None)

(* ---------- without a database ---------- *)

let test_cron () =
  (* 2026-11-18 14:30 UTC, a Wednesday. *)
  let tm = Unix.gmtime 1795012200. in
  Alcotest.(check (pair int int))
    "the time meant" (14, 30) (tm.tm_hour, tm.tm_min);
  let is expected cron =
    Alcotest.(check (result bool string))
      cron (Ok expected)
      (Errand.Private.cron_matches cron tm)
  in
  is true "* * * * *";
  is true "30 14 * * *";
  is false "31 14 * * *";
  is true "*/15 * * * *";
  is false "*/7 * * * *";
  is true "0-45/15 14 * * *";
  is true "5/1 * * * *";
  is false "31/1 * * * *";
  is true "30\t14\t*\t*\t*";
  is true "0,30 * * * *";
  is true "30 14 18 11 *";
  is false "30 14 19 11 *";
  is true "30 14 * * 3";
  is false "30 14 * * 1-2";
  is true "30 14 * * 0,3,7";
  (* A day and a weekday both given: either will do. *)
  is true "30 14 1 * 3";
  is true "30 14 18 * 1";
  is false "30 14 1 * 1";
  let bad cron =
    Alcotest.(check bool)
      (cron ^ " is refused") true
      (Result.is_error (Errand.Private.cron_matches cron tm))
  in
  bad "* * * *";
  bad "60 * * * *";
  bad "* 24 * * *";
  bad "*/0 * * * *";
  bad "5-1 * * * *";
  bad "a * * * *";
  Alcotest.check_raises "a schedule that can't be read"
    (Invalid_argument
       {|Errand.periodic: "soon": a schedule has five fields: minute hour day month weekday|})
    (fun () -> ignore (Errand.periodic ~name:"x" ~cron:"soon" (number "x") 0))

let test_backoff () =
  let at n = Errand.Private.default_backoff n in
  Alcotest.(check bool)
    "seconds after the first failure" true
    (at 1 >= 16. && at 1 <= 46.);
  Alcotest.(check bool)
    "a quarter of an hour after the fifth" true
    (at 5 >= 640. && at 5 <= 790.);
  Alcotest.(check bool)
    "always longer on average" true
    (at 10 > at 5 && at 5 > at 2)

let test_definitions () =
  let a = number_job "same" (fun _ _ -> Lwt.return_ok ()) in
  let b = number_job "same" (fun _ _ -> Lwt.return_ok ()) in
  let db = { Errand.use = (fun _ -> assert false) } in
  Alcotest.check_raises "two kinds with one name"
    (Invalid_argument "Errand: two handlers for the kind same") (fun () ->
      ignore (Errand.Worker.create db [ a.handler; b.handler ]));
  Alcotest.check_raises "a queue that runs nothing"
    (Invalid_argument "Errand.Worker.create: queue default runs no jobs")
    (fun () ->
      ignore (Errand.Worker.create ~queues:[ ("default", 0) ] db [ a.handler ]));
  Alcotest.check_raises "non-positive poll"
    (Invalid_argument "Errand.Worker.create: poll is not > 0") (fun () ->
      ignore (Errand.Worker.create ~poll:0. db [ a.handler ]));
  Alcotest.check_raises "non-positive lease"
    (Invalid_argument "Errand.Worker.create: lease is not > 0") (fun () ->
      ignore (Errand.Worker.create ~lease:(-1.) db [ a.handler ]));
  Alcotest.check_raises "negative shutdown_timeout"
    (Invalid_argument "Errand.Worker.create: shutdown_timeout is negative")
    (fun () ->
      ignore (Errand.Worker.create ~shutdown_timeout:(-1.) db [ a.handler ]));
  Alcotest.check_raises "negative retention"
    (Invalid_argument "Errand.Worker.create: retention is negative") (fun () ->
      ignore (Errand.Worker.create ~retention:(-1.) db [ a.handler ]))

(* ---------- listening ---------- *)

(* With a poll of a minute, a job run within a second was heard of. *)
let slow_poll = 60.

let ran_within what seconds cond =
  wait_until ~timeout:seconds what (fun () -> Lwt.return (cond ()))

let listening_worker url db handlers =
  let w = Errand.Worker.create ~poll:slow_poll ~listen:url db handlers in
  let run = Errand.Worker.run w in
  (* Its first look, and its LISTEN, are done. *)
  wait_until "the listener to connect" (fun () ->
      ok_lwt
        (db.use (fun (module C : CONN) ->
             C.find
               (Caqti_request.create ~oneshot:true Caqti_type.unit
                  Caqti_type.bool Caqti_mult.one (fun _ ->
                    Caqti_query.L
                      "SELECT count(*) > 0 FROM pg_stat_activity WHERE \
                       application_name = 'errand listener'"))
               ())))
  >|= fun () -> (w, run)

let test_listen url db =
  let ran = ref [] in
  let work =
    number_job "work" (fun _ n ->
        ran := n :: !ran;
        Lwt.return_ok ())
  in
  listening_worker url db [ work.handler ] >>= fun (w, run) ->
  enqueue db work 1 >>= fun _ ->
  ran_within "an enqueued job" 1. (fun () -> !ran = [ 1 ]) >>= fun () ->
  (* Many in one statement. *)
  ok_lwt (db.use (fun c -> Errand.enqueue_many c work.kind [ 2; 3; 4 ]))
  >>= fun _ ->
  ran_within "jobs enqueued together" 1. (fun () -> List.length !ran = 4)
  >>= fun () ->
  (* One that isn't due yet isn't announced, and isn't run. *)
  enqueue ~delay:3600. db work 5 >|= Option.get >>= fun late ->
  (* A retry from the admin is. *)
  exec db
    (Printf.sprintf "UPDATE errand_jobs SET state = 'discarded' WHERE id = %d"
       late)
  >>= fun () ->
  ok_lwt (db.use (fun c -> Errand.Admin.retry c late)) >>= fun _ ->
  ran_within "a retried job" 1. (fun () -> List.length !ran = 5) >>= fun () ->
  (* A rolled-back enqueue announces nothing, and runs nothing. *)
  ( db.use (fun (module C : CONN) ->
        C.with_transaction (fun () ->
            let open Lwt_result.Syntax in
            let* _ = Errand.enqueue (module C) work.kind 6 in
            Lwt.return_error
              (Caqti_error.request_failed ~uri:Uri.empty ~query:""
                 (Caqti_error.Msg "roll back"))))
  >|= fun _ -> () )
  >>= fun () ->
  Lwt_unix.sleep 0.3 >>= fun () ->
  Alcotest.(check int) "nothing rolled back ran" 5 (List.length !ran);
  Errand.Worker.stop w >>= fun () -> run

let test_listen_workflow url db =
  let order = ref [] in
  let step name =
    let kind = text name in
    ( kind,
      Errand.handle kind (fun _ _ ->
          order := name :: !order;
          Lwt.return_ok ()) )
  in
  let a, ha = step "a" and b, hb = step "b" and c, hc = step "c" in
  listening_worker url db [ ha; hb; hc ] >>= fun (w, run) ->
  let wf = Errand.Workflow.create () in
  let ta = Errand.Workflow.add wf "a" a "x" in
  let tb = Errand.Workflow.add wf "b" ~after:[ ta ] b "x" in
  let _ = Errand.Workflow.add wf "c" ~after:[ tb ] c "x" in
  ok_lwt (db.use (fun conn -> Errand.Workflow.enqueue conn wf)) >>= fun _ ->
  (* Each task is announced as the one before it completes. *)
  ran_within "three tasks one after another" 2. (fun () ->
      !order = [ "c"; "b"; "a" ])
  >>= fun () ->
  Errand.Worker.stop w >>= fun () -> run

let test_listen_reconnect url db =
  let ran = ref 0 in
  let work =
    number_job "work" (fun _ _ ->
        incr ran;
        Lwt.return_ok ())
  in
  listening_worker url db [ work.handler ] >>= fun (w, run) ->
  (* The listener's connection is cut, and a job enqueued while it is down:
     its notification is lost. The worker connects again, and looks. *)
  exec db
    "DO $$ BEGIN PERFORM pg_terminate_backend(pid) FROM pg_stat_activity WHERE \
     application_name = 'errand listener'; END $$"
  >>= fun () ->
  enqueue db work 1 >>= fun _ ->
  ran_within "the job enqueued while the listener was down" 5. (fun () ->
      !ran = 1)
  >>= fun () ->
  (* Only a listener back up could have run it, so soon: it hears again. *)
  enqueue db work 2 >>= fun _ ->
  ran_within "a job enqueued after it is back" 1. (fun () -> !ran = 2)
  >>= fun () ->
  Errand.Worker.stop w >>= fun () -> run

let test_listen_unreachable db =
  (* Nothing listens there: the worker polls, and stops when told. *)
  let ran = ref 0 in
  let work =
    number_job "work" (fun _ _ ->
        incr ran;
        Lwt.return_ok ())
  in
  let w =
    Errand.Worker.create ~poll:0.05
      ~listen:"postgresql://nobody@127.0.0.1:1/none" db [ work.handler ]
  in
  let run = Errand.Worker.run w in
  enqueue db work 1 >>= fun _ ->
  ran_within "a job, by polling" 2. (fun () -> !ran = 1) >>= fun () ->
  let t0 = Unix.gettimeofday () in
  Errand.Worker.stop w >>= fun () ->
  run >|= fun () ->
  Alcotest.(check bool) "stopped at once" true (Unix.gettimeofday () -. t0 < 1.)

(* ---------- tags, metadata, overrides ---------- *)

let on (db : Errand.db) f = ok_lwt (db.use f)

let test_tags_metadata db =
  let seen = ref [] in
  let k =
    Errand.kind "tagged" ~tags:[ "mail" ]
      ~backoff:(fun _ -> 0.)
      ~encode:string_of_int
      ~decode:(fun s -> Ok (int_of_string s))
  in
  let h =
    Errand.handle k (fun ctx _ ->
        seen :=
          ( ctx.kind,
            ctx.queue,
            ctx.max_attempts,
            ctx.tags,
            List.sort compare ctx.metadata )
          :: !seen;
        Lwt.return_ok ())
  in
  on db (fun c -> Errand.enqueue c k 1) >>= fun plain ->
  on db (fun c ->
      Errand.enqueue ~queue:"urgent" ~max_attempts:3 ~tags:[ "vip"; "mail" ]
        ~metadata:[ ("trace", `String "abc"); ("n", `Int 7) ]
        c k 2)
  >>= fun special ->
  let plain = Option.get plain and special = Option.get special in
  on db (fun c -> Errand.Admin.list ~tag:"vip" c) >>= fun vip ->
  on db (fun c -> Errand.Admin.list ~tag:"mail" c) >>= fun mail ->
  on db (fun c -> Errand.Admin.list ~queue:"urgent" c) >>= fun urgent ->
  on db (fun c -> Errand.Admin.list ~kind:"nothing" c) >>= fun none ->
  let ids = List.map (fun (j : Errand.Admin.info) -> j.id) in
  Alcotest.(check (list int)) "by tag" [ special ] (ids vip);
  Alcotest.(check (list int)) "the kind's tag" [ special; plain ] (ids mail);
  Alcotest.(check (list int)) "by queue" [ special ] (ids urgent);
  Alcotest.(check (list int)) "by kind" [] (ids none);
  on db (fun c -> Errand.Admin.get c special) >>= fun d ->
  let d = Option.get d in
  (* JSONB keeps an object's fields in an order of its own. *)
  let sorted m = List.sort compare m in
  Alcotest.(check string)
    "metadata kept" {|{"n":7,"trace":"abc"}|}
    (Yojson.Safe.to_string (`Assoc (sorted d.metadata)));
  drain db [ h ] >>= fun _ ->
  ok_lwt (Errand.drain ~queues:[ "urgent" ] db [ h ]) >|= fun _ ->
  Alcotest.(check bool)
    "the handler sees them" true
    (List.mem
       ( "tagged",
         "urgent",
         3,
         [ "vip"; "mail" ],
         [ ("n", `Int 7); ("trace", `String "abc") ] )
       !seen
    && List.mem ("tagged", "default", 20, [ "mail" ], []) !seen)

(* ---------- uniqueness ---------- *)

let test_unique_by db =
  (* Each kind in a queue of its own, so that draining one leaves the
     others be. *)
  let k ?unique name =
    Errand.kind name ~queue:name ?unique
      ~backoff:(fun _ -> 0.)
      ~encode:string_of_int
      ~decode:(fun s -> Ok (int_of_string s))
  in
  let added = Option.is_some in
  (* By argument. *)
  let by_args = k "by_args" ~unique:(Errand.unique ~by_args:true ()) in
  on db (fun c -> Errand.enqueue c by_args 1) >>= fun a ->
  on db (fun c -> Errand.enqueue c by_args 1) >>= fun b ->
  on db (fun c -> Errand.enqueue c by_args 2) >>= fun c2 ->
  Alcotest.(check (list bool))
    "one for each argument" [ true; false; true ]
    [ added a; added b; added c2 ];
  (* The kind alone: one at a time, whatever the argument. *)
  let one = k "one" ~unique:(Errand.unique ()) in
  on db (fun c -> Errand.enqueue c one 1) >>= fun a ->
  on db (fun c -> Errand.enqueue c one 2) >>= fun b ->
  Alcotest.(check (list bool))
    "one of the kind" [ true; false ]
    [ added a; added b ];
  (* By queue. *)
  let q = k "q" ~unique:(Errand.unique ~by_queue:true ()) in
  on db (fun c -> Errand.enqueue c q 1) >>= fun a ->
  on db (fun c -> Errand.enqueue ~queue:"other" c q 1) >>= fun b ->
  on db (fun c -> Errand.enqueue ~queue:"other" c q 1) >>= fun c3 ->
  Alcotest.(check (list bool))
    "one for each queue" [ true; true; false ]
    [ added a; added b; added c3 ];
  (* By period: the same hour, or the next. *)
  let hourly = k "hourly" ~unique:(Errand.unique ~period:3600. ()) in
  let hour = Float.floor (Unix.gettimeofday () /. 3600.) *. 3600. in
  on db (fun c -> Errand.enqueue ~at:(hour +. 10.) c hourly 1) >>= fun a ->
  on db (fun c -> Errand.enqueue ~at:(hour +. 20.) c hourly 2) >>= fun b ->
  on db (fun c -> Errand.enqueue ~at:(hour +. 3610.) c hourly 3) >>= fun c3 ->
  Alcotest.(check (list bool))
    "one for each hour" [ true; false; true ]
    [ added a; added b; added c3 ];
  (* Also once completed: once ever. *)
  let once =
    k "once" ~unique:(Errand.unique ~by_args:true ~also:[ `Completed ] ())
  in
  let h = Errand.handle once (fun _ _ -> Lwt.return_ok ()) in
  on db (fun c -> Errand.enqueue c once 1) >>= fun a ->
  ok_lwt (Errand.drain ~queues:[ "once" ] db [ h ]) >>= fun _ ->
  on db (fun c -> Errand.enqueue c once 1) >>= fun b ->
  Alcotest.(check (list bool))
    "not again once done" [ true; false ]
    [ added a; added b ];
  (* Without [also], free again once done. *)
  let hb = Errand.handle by_args (fun _ _ -> Lwt.return_ok ()) in
  ok_lwt (Errand.drain ~queues:[ "by_args" ] db [ hb ]) >>= fun _ ->
  on db (fun c -> Errand.enqueue c by_args 1) >>= fun again ->
  Alcotest.(check bool) "free again once done" true (added again);
  (* For each job of enqueue_many, the list's own repeats included. *)
  let many = k "many" ~unique:(Errand.unique ~by_args:true ()) in
  on db (fun c -> Errand.enqueue c many 1) >>= fun _ ->
  on db (fun c -> Errand.enqueue_many c many [ 1; 2; 2; 3 ]) >>= fun n ->
  Alcotest.(check int) "many, the repeats left out" 2 n;
  (* With a key: one more part. *)
  on db (fun c -> Errand.enqueue ~unique_key:"x" c one 9) >>= fun a ->
  on db (fun c -> Errand.enqueue ~unique_key:"x" c one 9) >|= fun b ->
  Alcotest.(check (list bool)) "with a key" [ true; false ] [ added a; added b ]

(* A table made by an earlier errand: its errors become JSON and its unique
   keys go on holding. *)
let test_upgrade db =
  exec db
    "DROP TABLE IF EXISTS errand_jobs, errand_periodic, errand_workflows, \
     errand_queues, errand_leader"
  >>= fun () ->
  exec db
    "CREATE TABLE errand_jobs (id BIGSERIAL PRIMARY KEY, kind TEXT NOT NULL, \
     queue TEXT NOT NULL DEFAULT 'default', args TEXT NOT NULL, state TEXT NOT \
     NULL DEFAULT 'available' CHECK (state IN ('available', 'running', \
     'completed', 'discarded', 'cancelled')), priority INTEGER NOT NULL \
     DEFAULT 0, run_at TIMESTAMPTZ NOT NULL DEFAULT now(), attempt INTEGER NOT \
     NULL DEFAULT 0, max_attempts INTEGER NOT NULL DEFAULT 20, locked_by TEXT, \
     locked_until TIMESTAMPTZ, unique_key TEXT, last_error TEXT, errors TEXT[] \
     NOT NULL DEFAULT '{}', created_at TIMESTAMPTZ NOT NULL DEFAULT now(), \
     finished_at TIMESTAMPTZ)"
  >>= fun () ->
  exec db
    "CREATE UNIQUE INDEX errand_jobs_unique ON errand_jobs (unique_key) WHERE \
     unique_key IS NOT NULL AND state IN ('available', 'running')"
  >>= fun () ->
  exec db
    "INSERT INTO errand_jobs (kind, args, state, errors, unique_key) VALUES \
     ('old', '1', 'discarded', '{first,second}', NULL), ('old', '2', \
     'available', '{}', 'k')"
  >>= fun () ->
  on db Errand.install >>= fun () ->
  on db Errand.install >>= fun () ->
  on db (fun c -> Errand.Admin.get c 1) >>= fun d ->
  Alcotest.(check (list (pair (option (float 0.)) string)))
    "old errors, with no time"
    [ (None, "first"); (None, "second") ]
    (List.map
       (fun (f : Errand.Admin.failure) -> (f.at, f.error))
       (Option.get d).errors);
  let noop = number_job "old" (fun _ _ -> Lwt.return_ok ()) in
  enqueue ~unique_key:"k" db noop 3 >|= fun again ->
  Alcotest.(check bool) "an old key still holds" true (again = None)

(* ---------- retention ---------- *)

let test_retention_by_state db =
  let noop = number_job "noop" (fun _ _ -> Lwt.return_ok ()) in
  (* A job of each finished state, an hour old. *)
  Lwt_list.map_s
    (fun state ->
      enqueue db noop 1 >|= Option.get >>= fun id ->
      exec db
        (Printf.sprintf
           "UPDATE errand_jobs SET state = '%s', finished_at = now() - \
            interval '1 hour' WHERE id = %d"
           state id)
      >|= fun () -> (state, id))
    [ "completed"; "cancelled"; "discarded" ]
  >>= fun finished ->
  let w =
    Errand.Worker.create ~poll:0.05 ~lease:0.3 ~retention:60.
      ~cancelled_retention:86400. ~discarded_retention:600. db [ noop.handler ]
  in
  let run = Errand.Worker.run w in
  wait_until "old jobs deleted" (fun () ->
      jobs db >|= fun js -> List.length js = 1)
  >>= fun () ->
  Errand.Worker.stop w >>= fun () ->
  run >>= fun () ->
  jobs db >|= fun left ->
  Alcotest.(check (list int))
    "the cancelled job, kept a day, is left"
    [ List.assoc "cancelled" finished ]
    (List.map (fun (j : Errand.Admin.info) -> j.id) left)

(* ---------- queues ---------- *)

let test_pause db =
  let ran = ref 0 in
  let work =
    number_job "work" (fun _ _ ->
        incr ran;
        Lwt.return_ok ())
  in
  on db (fun c -> Errand.Admin.pause c "default") >>= fun () ->
  on db (fun c -> Errand.Admin.pause c "default") >>= fun () ->
  on db (fun c -> Errand.Admin.pause c "idle") >>= fun () ->
  enqueue db work 1 >>= fun _ ->
  drain db [ work.handler ] >>= fun n ->
  Alcotest.(check int) "nothing taken from a paused queue" 0 n;
  on db Errand.Admin.queues >>= fun qs ->
  Alcotest.(check (list (pair string bool)))
    "the queues, paused"
    [ ("default", true); ("idle", true) ]
    (List.map
       (fun (q : Errand.Admin.queue) -> (q.name, q.paused_at <> None))
       qs);
  on db (fun c -> Errand.Admin.resume c "default") >>= fun () ->
  drain db [ work.handler ] >>= fun n ->
  Alcotest.(check int) "taken once resumed" 1 n;
  on db Errand.Admin.queues >|= fun qs ->
  Alcotest.(check (list (pair string bool)))
    "resumed"
    [ ("default", false); ("idle", true) ]
    (List.map
       (fun (q : Errand.Admin.queue) -> (q.name, q.paused_at <> None))
       qs)

let test_pause_listening url db =
  let ran = ref 0 in
  let work =
    number_job "work" (fun _ _ ->
        incr ran;
        Lwt.return_ok ())
  in
  on db (fun c -> Errand.Admin.pause c "default") >>= fun () ->
  listening_worker url db [ work.handler ] >>= fun (w, run) ->
  enqueue db work 1 >>= fun _ ->
  Lwt_unix.sleep 0.3 >>= fun () ->
  Alcotest.(check int) "not run while paused" 0 !ran;
  on db (fun c -> Errand.Admin.resume c "default") >>= fun () ->
  ran_within "run once resumed" 1. (fun () -> !ran = 1) >>= fun () ->
  Errand.Worker.stop w >>= fun () -> run

(* ---------- cancelling a running job ---------- *)

let cancel_running_with make_worker db =
  let started = ref [] and stopped = ref 0 in
  let long =
    number_job "long" (fun ctx _ ->
        started := ctx.id :: !started;
        Lwt.catch
          (fun () -> Lwt_unix.sleep 30. >|= fun () -> Ok ())
          (fun e ->
            incr stopped;
            Lwt.fail e))
  in
  let w = make_worker [ long.handler ] in
  let events = ref [] in
  let _ = Errand.Worker.subscribe w (fun e -> events := e.outcome :: !events) in
  let run = Errand.Worker.run w in
  enqueue db long 1 >|= Option.get >>= fun id ->
  wait_until "the job to start" (fun () -> Lwt.return (!started <> []))
  >>= fun () ->
  on db (fun c -> Errand.Admin.cancel c id) >>= fun asked ->
  Alcotest.(check bool) "cancelling a running job is asked for" true asked;
  wait_until ~timeout:3. "the job to be cancelled" (fun () ->
      state db id >|= ( = ) "cancelled")
  >>= fun () ->
  Alcotest.(check int) "its promise was cancelled" 1 !stopped;
  Alcotest.(check bool)
    "an event says so" true
    (List.exists (function `Cancelled _ -> true | _ -> false) !events);
  on db (fun c -> Errand.Admin.get c id) >>= fun d ->
  Alcotest.(check bool)
    "when it was asked is kept" true
    ((Option.get d).cancel_requested_at <> None);
  (* Retried, it runs again, and isn't cancelled again. *)
  on db (fun c -> Errand.Admin.retry c id) >>= fun _ ->
  wait_until "it runs again" (fun () -> Lwt.return (List.length !started = 2))
  >>= fun () ->
  state db id >>= fun s ->
  Alcotest.(check string) "running again" "running" s;
  Errand.Worker.stop w >>= fun () -> run

let test_cancel_running db =
  (* Heard at the next heartbeat. *)
  cancel_running_with
    (fun hs ->
      Errand.Worker.create ~poll:0.05 ~lease:0.6 ~shutdown_timeout:0.1 db hs)
    db

let test_cancel_running_listening url db =
  (* Heard at once: the heartbeat is ten seconds away. *)
  cancel_running_with
    (fun hs ->
      Errand.Worker.create ~poll:0.05 ~listen:url ~shutdown_timeout:0.1 db hs)
    db

let test_cancel_in_transaction db =
  let started = ref false in
  let k = number "tx" in
  let h =
    Errand.handle_in_transaction k (fun _ (module C : CONN) _ ->
        started := true;
        let open Lwt_result.Syntax in
        let* () =
          C.exec
            (Caqti_request.create ~oneshot:true Caqti_type.unit Caqti_type.unit
               Caqti_mult.zero (fun _ ->
                 Caqti_query.L
                   "CREATE TABLE IF NOT EXISTS errand_tx_mark (x int)"))
            ()
          |> Lwt_result.map_error (fun e -> `Retry (Caqti_error.show e))
        in
        Lwt_unix.sleep 30. >|= fun () -> Ok ())
  in
  let w =
    Errand.Worker.create ~poll:0.05 ~lease:0.6 ~shutdown_timeout:0.1 db [ h ]
  in
  let run = Errand.Worker.run w in
  enqueue_kind db k 1 >|= Option.get >>= fun id ->
  wait_until "the job to start" (fun () -> Lwt.return !started) >>= fun () ->
  on db (fun c -> Errand.Admin.cancel c id) >>= fun _ ->
  wait_until ~timeout:3. "cancelled" (fun () ->
      state db id >|= ( = ) "cancelled")
  >>= fun () ->
  Errand.Worker.stop w >>= fun () ->
  run >>= fun () ->
  on db (fun (module C : CONN) ->
      C.find
        (Caqti_request.create ~oneshot:true Caqti_type.unit Caqti_type.bool
           Caqti_mult.one (fun _ ->
             Caqti_query.L "SELECT to_regclass('errand_tx_mark') IS NULL"))
        ())
  >|= fun rolled_back ->
  Alcotest.(check bool) "its transaction was rolled back" true rolled_back

(* ---------- middleware and events ---------- *)

let test_middleware_events db =
  let trail = ref [] in
  let note s = trail := s :: !trail in
  let mw name : Errand.middleware =
   fun ctx run ->
    note (Printf.sprintf "%s in %s" name ctx.kind);
    run () >|= fun r ->
    note (name ^ " out");
    r
  in
  (* One that turns a job's success into a discard, for kind "veto". *)
  let veto : Errand.middleware =
   fun ctx run ->
    run () >|= fun r ->
    if ctx.kind = "veto" then Error (`Discard "vetoed") else r
  in
  let ok =
    number_job "ok" (fun _ _ ->
        note "job";
        Lwt.return_ok ())
  in
  let flaky =
    number_job ~max_attempts:2 "flaky" (fun _ _ ->
        Lwt.return_error (`Retry "flake"))
  in
  let vetoed = number_job "veto" (fun _ _ -> Lwt.return_ok ()) in
  let w =
    Errand.Worker.create ~poll:0.05
      ~middleware:[ mw "a"; mw "b"; veto ]
      db
      [ ok.handler; flaky.handler; vetoed.handler ]
  in
  let events = ref [] in
  let subscription =
    Errand.Worker.subscribe w (fun e ->
        events := (e.job.kind, e.outcome) :: !events)
  in
  let _ =
    Errand.Worker.subscribe w (fun _ -> failwith "a subscriber that fails")
  in
  let run = Errand.Worker.run w in
  enqueue db ok 1 >>= fun _ ->
  wait_until "ok's event" (fun () -> Lwt.return (List.mem_assoc "ok" !events))
  >>= fun () ->
  Alcotest.(check (list string))
    "the first middleware outermost"
    [ "a in ok"; "b in ok"; "job"; "b out"; "a out" ]
    (List.rev !trail);
  enqueue db flaky 1 >>= fun _ ->
  enqueue db vetoed 1 >>= fun _ ->
  wait_until "the other events" (fun () ->
      Lwt.return
        (List.length (List.filter (fun (k, _) -> k = "flaky") !events) = 2
        && List.mem_assoc "veto" !events))
  >>= fun () ->
  let of_kind k =
    List.rev
      (List.filter_map (fun (k', o) -> if k = k' then Some o else None) !events)
  in
  Alcotest.(check bool) "ok completed" true (of_kind "ok" = [ `Completed ]);
  Alcotest.(check bool)
    "flaky retried, then discarded" true
    (of_kind "flaky" = [ `Retried "flake"; `Discarded "flake" ]);
  Alcotest.(check bool)
    "veto discarded by its middleware" true
    (of_kind "veto" = [ `Discarded "vetoed" ]);
  Errand.Worker.unsubscribe subscription;
  let before = List.length !events in
  enqueue db ok 2 >>= fun _ ->
  wait_until "ok to run again" (fun () ->
      Lwt.return (List.length (List.filter (( = ) "job") !trail) = 2))
  >>= fun () ->
  Lwt_unix.sleep 0.1 >>= fun () ->
  Alcotest.(check int) "unsubscribed" before (List.length !events);
  Errand.Worker.stop w >>= fun () -> run

(* ---------- test helpers ---------- *)

let test_testing db =
  let k = number "welcome" in
  enqueue_kind db k 1 >>= fun _ ->
  enqueue_kind db k 2 >>= fun _ ->
  on db (fun c -> Errand.enqueue ~queue:"other" c k 3) >>= fun _ ->
  on db (fun c -> Errand.Testing.enqueued c k) >>= fun all ->
  on db (fun c -> Errand.Testing.enqueued ~queue:"other" c k) >>= fun other ->
  on db (fun c -> Errand.Testing.enqueued ~state:"completed" c k)
  >>= fun done_ ->
  on db (fun c -> Errand.Testing.enqueued c (number "nothing")) >|= fun none ->
  Alcotest.(check (list int)) "every one, oldest first" [ 1; 2; 3 ] all;
  Alcotest.(check (list int)) "by queue" [ 3 ] other;
  Alcotest.(check (list int)) "by state" [] done_;
  Alcotest.(check (list int)) "of another kind" [] none

(* ---------- the leader ---------- *)

let test_leader db =
  let noop = number_job "noop" (fun _ _ -> Lwt.return_ok ()) in
  let make () =
    Errand.Worker.create ~poll:0.05 ~lease:0.3 db [ noop.handler ]
  in
  let a = make () and b = make () in
  let ra = Errand.Worker.run a and rb = Errand.Worker.run b in
  let leaders () = List.length (List.filter Errand.Worker.is_leader [ a; b ]) in
  wait_until "a leader" (fun () -> Lwt.return (leaders () = 1)) >>= fun () ->
  Lwt_unix.sleep 0.5 >>= fun () ->
  Alcotest.(check int) "one leader, and only one" 1 (leaders ());
  let leader, other, rl, ro =
    if Errand.Worker.is_leader a then (a, b, ra, rb) else (b, a, rb, ra)
  in
  Errand.Worker.stop leader >>= fun () ->
  rl >>= fun () ->
  wait_until ~timeout:2. "the other to lead" (fun () ->
      Lwt.return (Errand.Worker.is_leader other))
  >>= fun () ->
  Errand.Worker.stop other >>= fun () -> ro

let () =
  let t name f = Alcotest.test_case name `Quick f in
  Alcotest.run "errand"
    [
      ( "plain",
        [
          t "schedules" test_cron;
          t "backoff" test_backoff;
          t "definitions" test_definitions;
        ] );
      ( "postgres",
        match Sys.getenv_opt "ERRAND_TEST_PG_URL" with
        | None ->
            [ t "set ERRAND_TEST_PG_URL to run" (fun () -> Alcotest.skip ()) ]
        | Some url ->
            let t name f = t name (with_db url f) in
            [
              t "runs a job" test_runs;
              t "in the caller's transaction" test_transaction;
              t "delay and priority" test_delay_priority;
              t "unique keys" test_unique;
              t "retries" test_retries;
              t "other outcomes" test_outcomes;
              t "a kind the worker doesn't have" test_unknown_kind;
              t "timeout" test_timeout;
              t "at a time" test_at;
              t "many at once" test_many;
              t "in the job's transaction" test_in_transaction;
              t "two workers" test_worker;
              t "enqueued while running" test_enqueued_while_running;
              t "a lost worker's job" test_lost_worker;
              t "a lease is kept" test_lease_kept;
              t "a lease that is lost" test_lease_lost;
              t "a worker's schedule" test_worker_schedule;
              t "shutdown" test_shutdown;
              t "shutdown keeps lease" test_shutdown_keeps_lease;
              t "schedules" test_schedule;
              t "admin" test_admin;
              t "jobs that lead to other jobs" test_chain;
              t "a workflow" test_workflow;
              t "a workflow's task that fails" test_workflow_failure;
              t "a join, its tasks done at once" test_workflow_concurrent;
              t "workflow rules" test_workflow_rules;
              t "a workflow's ignored failures" test_workflow_ignore;
              t "a workflow cancelled and retried" test_workflow_cancel_retry;
              t "a workflow extended" test_workflow_extend;
              t "a workflow's outputs" test_workflow_outputs;
              t "a workflow's conditions" test_workflow_conditions;
              t "a workflow's typed outputs" test_workflow_typed_outputs;
              t "a workflow's retention" test_workflow_retention;
              t "listening" (test_listen url);
              t "listening: a workflow" (test_listen_workflow url);
              t "listening: connecting again" (test_listen_reconnect url);
              t "listening: no database there" test_listen_unreachable;
              t "tags, metadata, overrides" test_tags_metadata;
              t "unique by" test_unique_by;
              t "an older table" test_upgrade;
              t "retention by state" test_retention_by_state;
              t "pausing a queue" test_pause;
              t "pausing, listening" (test_pause_listening url);
              t "cancelling a running job" test_cancel_running;
              t "cancelling, listening" (test_cancel_running_listening url);
              t "cancelling in a transaction" test_cancel_in_transaction;
              t "middleware and events" test_middleware_events;
              t "Testing" test_testing;
              t "the leader" test_leader;
            ] );
    ]
