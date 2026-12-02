(* The page against PostgreSQL, when ERRAND_TEST_PG_URL is set (see
   scripts/test-pg.sh). Requests go through Dream.test, with no server. *)

open Lwt.Infix

module type CONN = Caqti_lwt.CONNECTION

let ok = function Ok x -> x | Error e -> Alcotest.fail (Caqti_error.show e)

let exec (db : Errand.db) sql =
  db.use (fun (module C : CONN) ->
      C.exec
        (Caqti_request.create ~oneshot:true Caqti_type.unit Caqti_type.unit
           Caqti_mult.zero (fun _ -> Caqti_query.L sql))
        ())
  >|= ok

(* A kind that always gives up, so a job of it ends discarded. *)
let doomed = Errand.kind "doomed" ~queue:"mail" ~encode:Fun.id ~decode:Result.ok

let doomed_handler =
  Errand.handle doomed (fun _ _ -> Lwt.return_error (`Discard "no <such> user"))

let app db =
  Dream.memory_sessions
  @@ Dream.router [ Errand_admin.routes ~prefix:"/admin/jobs/" db ]

let contains ~sub s =
  let n = String.length sub in
  let rec go i =
    i + n <= String.length s && (String.sub s i n = sub || go (i + 1))
  in
  go 0

(* Reading the API's answers. *)
open Yojson.Safe.Util

let str key json = member key json |> to_string

(* That [s] has [sub] in it, showing [s] when it hasn't. *)
let check_contains name sub s =
  if not (contains ~sub s) then Alcotest.failf "%s: no %s in\n%s" name sub s

(* The text between [before] and the next ["\""] after it. *)
let between ~before s =
  let n = String.length before in
  let rec find i =
    if i + n > String.length s then Alcotest.failf "no %S in the page" before
    else if String.sub s i n = before then i + n
    else find (i + 1)
  in
  let start = find 0 in
  String.sub s start (String.index_from s start '"' - start)

(* Fresh tables, on a pool as a program would have. Each step runs to its end
   on its own: Dream.test runs Lwt_main.run itself, so it can't be inside one. *)
let connect url =
  match Caqti_lwt_unix.connect_pool (Uri.of_string url) with
  | Error e -> Alcotest.fail (Caqti_error.show e)
  | Ok pool ->
      let db = { Errand.use = (fun f -> Caqti_lwt_unix.Pool.use f pool) } in
      Lwt_main.run
        ( exec db
            "DROP TABLE IF EXISTS errand_jobs, errand_periodic, \
             errand_workflows, errand_queues, errand_leader"
        >>= fun () -> db.use Errand.install >|= ok );
      db

let status res = Dream.status_to_int (Dream.status res)

let get app target =
  let res = Dream.test app (Dream.request ~target "") in
  (res, Lwt_main.run (Dream.body res))

(* The page is a shell that loads app.js; the work is in the API. *)
let page_and_assets url () =
  let app = app (connect url) in
  let res, html = get app "/admin/jobs/" in
  Alcotest.(check int) "the page" 200 (status res);
  check_contains "loads the app" {|src="/admin/jobs/assets/app.js"|} html;
  check_contains "maps preact to its file"
    {|"preact":"/admin/jobs/assets/preact.js"|} html;
  let res, _ = get app "/admin/jobs/42" in
  Alcotest.(check int) "a job's page is the same page" 200 (status res);
  List.iter
    (fun (file, content_type) ->
      let res, body = get app ("/admin/jobs/assets/" ^ file) in
      Alcotest.(check (pair int (option string)))
        file (200, Some content_type)
        (status res, Dream.header res "Content-Type");
      Alcotest.(check bool)
        (file ^ " is not empty") true
        (String.length body > 100))
    [
      ("app.js", "text/javascript");
      ("preact.js", "text/javascript");
      ("preact-hooks.js", "text/javascript");
      ("htm.js", "text/javascript");
      ("style.css", "text/css");
    ];
  let res, _ = get app "/admin/jobs/assets/nope.js" in
  Alcotest.(check int) "no other files" 404 (status res)

let api_lists_gets_and_changes url () =
  let db = connect url in
  let id =
    Lwt_main.run
      ( db.use (fun c -> Errand.enqueue c doomed "ann") >|= ok >>= fun id ->
        Errand.drain db [ doomed_handler ] >|= ok >|= fun _ -> Option.get id )
  in
  let app = app db in
  let res, body = get app "/admin/jobs/api/jobs?state=discarded" in
  Alcotest.(check (pair int (option string)))
    "the list, as JSON"
    (200, Some "application/json")
    (status res, Dream.header res "Content-Type");
  let list = Yojson.Safe.from_string body in
  Alcotest.(check (list (triple string string int)))
    "counts by queue and state"
    [ ("mail", "discarded", 1) ]
    (member "counts" list |> to_list
    |> List.map (fun c ->
        (str "queue" c, str "state" c, member "count" c |> to_int)));
  let jobs = member "jobs" list |> to_list in
  Alcotest.(check (list (triple int string string)))
    "the job, with its error as it is"
    [ (id, "doomed", "no <such> user") ]
    (List.map
       (fun j -> (member "id" j |> to_int, str "kind" j, str "last_error" j))
       jobs);
  let res, body = get app (Printf.sprintf "/admin/jobs/api/jobs/%d" id) in
  Alcotest.(check int) "one job" 200 (status res);
  let job = Yojson.Safe.from_string body in
  Alcotest.(check (pair string (list string)))
    "with its argument and errors"
    ("ann", [ "no <such> user" ])
    ( str "args" job,
      member "errors" job |> to_list
      |> List.map (fun e -> member "error" e |> to_string) );
  Alcotest.(check bool)
    "times are numbers" true
    (match member "created_at" job with `Float _ -> true | _ -> false);
  let res, body = get app "/admin/jobs/api/jobs/999999" in
  Alcotest.(check (pair int string))
    "no such job"
    (404, "There is no job 999999.")
    (status res, Yojson.Safe.from_string body |> str "error");
  (* Changing a job needs the session's CSRF token, from the page. *)
  let res, html = get app "/admin/jobs/" in
  let cookie =
    match Dream.header res "Set-Cookie" with
    | Some c -> List.hd (String.split_on_char ';' c)
    | None -> Alcotest.fail "no session cookie"
  in
  let token = between ~before:{|data-csrf="|} html in
  let post action token =
    let res =
      Dream.test app
        (Dream.request ~method_:`POST
           ~target:(Printf.sprintf "/admin/jobs/api/jobs/%d/%s" id action)
           ~headers:[ ("Cookie", cookie); ("X-CSRF-Token", token) ]
           "")
    in
    let body = Yojson.Safe.from_string (Lwt_main.run (Dream.body res)) in
    (status res, body)
  in
  let changed (code, body) = (code, member "changed" body |> to_bool) in
  Alcotest.(check int)
    "a forged token is refused" 403
    (fst (post "retry" "forged"));
  Alcotest.(check (pair int bool))
    "retried" (200, true)
    (changed (post "retry" token));
  Alcotest.(check (pair int bool))
    "not twice" (200, false)
    (changed (post "retry" token));
  let state () =
    Lwt_main.run (db.use (fun c -> Errand.Admin.get c id) >|= ok) |> Option.get
    |> fun (d : Errand.Admin.detail) -> d.info.state
  in
  Alcotest.(check string) "due again" "available" (state ());
  Alcotest.(check (pair int bool))
    "cancelled" (200, true)
    (changed (post "cancel" token));
  Alcotest.(check string) "now cancelled" "cancelled" (state ())

(* A workflow whose first task fails: listed, shown, and retried. *)
let api_workflows url () =
  let db = connect url in
  let after = Errand.kind "after" ~encode:Fun.id ~decode:Result.ok in
  let w = Errand.Workflow.create ~name:"signup" () in
  let first = Errand.Workflow.add w "send" doomed "ann" in
  let _ = Errand.Workflow.add w "follow up" ~after:[ first ] after "ann" in
  let id = Errand.Workflow.id w in
  Lwt_main.run
    ( db.use (fun c -> Errand.Workflow.enqueue c w) >|= ok >>= fun _ ->
      Errand.drain db [ doomed_handler ] >|= ok >|= ignore );
  let app = app db in
  let _, body = get app "/admin/jobs/api/workflows" in
  let listed = Yojson.Safe.from_string body |> member "workflows" |> to_list in
  Alcotest.(check (list (pair string string)))
    "listed, by name"
    [ (id, "signup") ]
    (List.map (fun w -> (str "id" w, str "name" w)) listed);
  Alcotest.(check (list (pair string int)))
    "with its tasks by state"
    [ ("cancelled", 1); ("discarded", 1) ]
    (member "counts" (List.hd listed)
    |> to_assoc
    |> List.map (fun (k, v) -> (k, to_int v)));
  let res, body = get app ("/admin/jobs/api/workflows/" ^ id) in
  Alcotest.(check int) "one workflow" 200 (status res);
  let tasks = Yojson.Safe.from_string body |> member "tasks" |> to_list in
  Alcotest.(check (list (triple string string (list string))))
    "its tasks, what they wait for, and why one was cancelled"
    [ ("send", "discarded", []); ("follow up", "cancelled", [ "send" ]) ]
    (List.map
       (fun t ->
         ( str "task" t,
           str "state" t,
           member "deps" t |> to_list |> List.map to_string ))
       tasks);
  let res, _ = get app "/admin/jobs/api/workflows/no-such" in
  Alcotest.(check int) "no such workflow" 404 (status res);
  let res, html = get app ("/admin/jobs/workflows/" ^ id) in
  Alcotest.(check int) "its page" 200 (status res);
  let cookie =
    match Dream.header res "Set-Cookie" with
    | Some c -> List.hd (String.split_on_char ';' c)
    | None -> Alcotest.fail "no session cookie"
  in
  let token = between ~before:{|data-csrf="|} html in
  let post target =
    let res =
      Dream.test app
        (Dream.request ~method_:`POST ~target
           ~headers:[ ("Cookie", cookie); ("X-CSRF-Token", token) ]
           "")
    in
    (status res, Yojson.Safe.from_string (Lwt_main.run (Dream.body res)))
  in
  let code, body =
    post ("/admin/jobs/api/workflows/" ^ id ^ "/retry?mode=failed")
  in
  Alcotest.(check (pair int int))
    "retried, both" (200, 2)
    (code, member "retried" body |> to_int);
  let code, _ = post ("/admin/jobs/api/workflows/" ^ id ^ "/retry") in
  Alcotest.(check int) "not while it runs" 409 code;
  let code, body = post ("/admin/jobs/api/workflows/" ^ id ^ "/cancel") in
  Alcotest.(check (pair int int))
    "cancelled, both" (200, 2)
    (code, member "cancelled" body |> to_int)

let () =
  let pg =
    match Sys.getenv_opt "ERRAND_TEST_PG_URL" with
    | None -> []
    | Some url ->
        [
          ( "page",
            [
              Alcotest.test_case "page and assets" `Quick (page_and_assets url);
              Alcotest.test_case "api" `Quick (api_lists_gets_and_changes url);
              Alcotest.test_case "workflows" `Quick (api_workflows url);
            ] );
        ]
  in
  Alcotest.run "errand-admin" (("none", []) :: pg)
