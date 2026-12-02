(* The server half of the jobs page: an HTML shell, the scripts it loads, and
   a small JSON API over Errand.Admin. The page itself is admin/app.js. *)

let states =
  [ "pending"; "available"; "running"; "completed"; "discarded"; "cancelled" ]

(* "/admin/jobs/" and "/admin/jobs" are the same mount; "/" is the root. *)
let normalize prefix =
  let p =
    if String.length prefix > 0 && prefix.[0] = '/' then prefix
    else "/" ^ prefix
  in
  let rec strip p =
    let n = String.length p in
    if n > 1 && p.[n - 1] = '/' then strip (String.sub p 0 (n - 1)) else p
  in
  match strip p with "/" -> "" | p -> p

(* ---------- JSON ---------- *)

let option f = function None -> `Null | Some x -> f x
let string s = `String s
let float f = `Float f

let info_fields (j : Errand.Admin.info) =
  [
    ("id", `Int j.id);
    ("kind", `String j.kind);
    ("queue", `String j.queue);
    ("state", `String j.state);
    ("attempt", `Int j.attempt);
    ("max_attempts", `Int j.max_attempts);
    ("last_error", option string j.last_error);
    ("tags", `List (List.map string j.tags));
  ]

let failure_json (f : Errand.Admin.failure) : Yojson.Safe.t =
  `Assoc
    [
      ("at", option float f.at);
      ("attempt", `Int f.attempt);
      ("error", `String f.error);
    ]

let detail_json (d : Errand.Admin.detail) : Yojson.Safe.t =
  `Assoc
    (info_fields d.info
    @ [
        ("args", `String d.args);
        ("priority", `Int d.priority);
        ("run_at", `Float d.run_at);
        ("created_at", `Float d.created_at);
        ("finished_at", option float d.finished_at);
        ("locked_by", option string d.locked_by);
        ("locked_until", option float d.locked_until);
        ("unique_key", option string d.unique_key);
        ("errors", `List (List.map failure_json d.errors));
        ("metadata", `Assoc d.metadata);
        ("cancel_requested_at", option float d.cancel_requested_at);
        ( "workflow",
          option
            (fun (id, task) ->
              `Assoc [ ("id", `String id); ("task", `String task) ])
            d.workflow );
        ("deps", `List (List.map string d.deps));
        ("blocked_by", option string d.blocked_by);
      ])

let count_json (queue, state, count) : Yojson.Safe.t =
  `Assoc
    [
      ("queue", `String queue); ("state", `String state); ("count", `Int count);
    ]

let json ?status (body : Yojson.Safe.t) =
  Dream.json ?status (Yojson.Safe.to_string body)

(* ---------- the API ---------- *)

let ( let* ) = Lwt.bind
let error status message = json ~status (`Assoc [ ("error", `String message) ])

let db_error e =
  Dream.log "errand-admin: %s" (Caqti_error.show e);
  error `Internal_Server_Error
    "The jobs table couldn't be read. The error is in the log."

let with_id req f =
  match int_of_string_opt (Dream.param req "id") with
  | None -> error `Not_Found "No such job."
  | Some id -> f id

(* GET api/jobs?state=…: the counts by queue and state, and the newest jobs. *)
let list_jobs (db : Errand.db) req =
  let state =
    match Dream.query req "state" with
    | Some s when List.mem s states -> Some s
    | _ -> None
  in
  let nonempty k =
    match Dream.query req k with Some "" | None -> None | Some v -> Some v
  in
  let queue = nonempty "queue" and tag = nonempty "tag" in
  let* r =
    db.use (fun c ->
        Lwt_result.bind (Errand.Admin.counts c) (fun counts ->
            Lwt_result.bind (Errand.Admin.queues c) (fun queues ->
                Lwt_result.map
                  (fun jobs -> (counts, queues, jobs))
                  (Errand.Admin.list ?state ?queue ?tag c))))
  in
  match r with
  | Error e -> db_error e
  | Ok (counts, queues, jobs) ->
      json
        (`Assoc
           [
             ("counts", `List (List.map count_json counts));
             ( "queues",
               `List
                 (List.map
                    (fun (q : Errand.Admin.queue) ->
                      `Assoc
                        [
                          ("name", `String q.name);
                          ("paused_at", option float q.paused_at);
                        ])
                    queues) );
             ("jobs", `List (List.map (fun j -> `Assoc (info_fields j)) jobs));
           ])

(* GET api/jobs/:id *)
let get_job (db : Errand.db) req =
  with_id req (fun id ->
      let* r = db.use (fun c -> Errand.Admin.get c id) in
      match r with
      | Error e -> db_error e
      | Ok None -> error `Not_Found (Printf.sprintf "There is no job %d." id)
      | Ok (Some d) -> json (detail_json d))

(* A change, with the page's CSRF token in the X-CSRF-Token header. *)
let with_csrf req f =
  let token = Option.value (Dream.header req "X-CSRF-Token") ~default:"" in
  let* valid = Dream.verify_csrf_token req token in
  match valid with
  | `Expired _ | `Wrong_session | `Invalid ->
      error `Forbidden "The page is out of date: reload it and try again."
  | `Ok -> f ()

(* POST api/jobs/:id/cancel and …/retry *)
let change (db : Errand.db) f req =
  with_id req (fun id ->
      with_csrf req (fun () ->
          let* r = db.use (fun c -> f c id) in
          match r with
          | Error e -> db_error e
          | Ok changed -> json (`Assoc [ ("changed", `Bool changed) ])))

(* POST api/queues/:queue/pause and …/resume *)
let queue_change (db : Errand.db) f req =
  let queue = Dream.param req "queue" in
  with_csrf req (fun () ->
      let* r = db.use (fun c -> f c queue) in
      match r with
      | Error e -> db_error e
      | Ok () -> json (`Assoc [ ("changed", `Bool true) ]))

(* ---------- workflows ---------- *)

let task_json (t : Errand.Workflow.task_info) : Yojson.Safe.t =
  `Assoc
    [
      ("job", `Int t.job);
      ("task", `String t.task);
      ("kind", `String t.kind);
      ("queue", `String t.queue);
      ("state", `String t.state);
      ("attempt", `Int t.attempt);
      ("max_attempts", `Int t.max_attempts);
      ("deps", `List (List.map string t.deps));
      ("ignore", `List (List.map string t.ignore));
      ("blocked_by", option string t.blocked_by);
      ("output", option string t.output);
      ("condition", option string t.condition);
      ("last_error", option string t.last_error);
      ("finished_at", option float t.finished_at);
    ]

let counts_json counts : Yojson.Safe.t =
  `Assoc (List.map (fun (state, n) -> (state, `Int n)) counts)

(* GET api/workflows *)
let list_workflows (db : Errand.db) _req =
  let* r = db.use (Errand.Workflow.list ~limit:100) in
  match r with
  | Error e -> db_error e
  | Ok ws ->
      json
        (`Assoc
           [
             ( "workflows",
               `List
                 (List.map
                    (fun (w : Errand.Workflow.summary) ->
                      `Assoc
                        [
                          ("id", `String w.id);
                          ("name", option string w.name);
                          ("attempt", `Int w.attempt);
                          ("created_at", `Float w.created_at);
                          ("counts", counts_json w.counts);
                        ])
                    ws) );
           ])

let no_workflow id =
  error `Not_Found (Printf.sprintf "There is no workflow %s." id)

(* GET api/workflows/:wid *)
let get_workflow (db : Errand.db) req =
  let id = Dream.param req "wid" in
  let* r = db.use (fun c -> Errand.Workflow.load c id) in
  match r with
  | Error e -> db_error e
  | Ok None -> no_workflow id
  | Ok (Some w) ->
      json
        (`Assoc
           [
             ("id", `String w.id);
             ("name", option string w.name);
             ("attempt", `Int w.attempt);
             ("created_at", `Float w.created_at);
             ("tasks", `List (List.map task_json w.tasks));
           ])

(* POST api/workflows/:wid/cancel *)
let cancel_workflow (db : Errand.db) req =
  let id = Dream.param req "wid" in
  with_csrf req (fun () ->
      let* r = db.use (fun c -> Errand.Workflow.cancel c id) in
      match r with
      | Error e -> db_error e
      | Ok n -> json (`Assoc [ ("cancelled", `Int n) ]))

(* POST api/workflows/:wid/retry?mode=all|failed|failed_and_downstream&reset=1 *)
let retry_workflow (db : Errand.db) req =
  let id = Dream.param req "wid" in
  let mode =
    match Dream.query req "mode" with
    | Some "failed" -> `Failed
    | Some "failed_and_downstream" -> `Failed_and_downstream
    | _ -> `All
  in
  let reset_history = Dream.query req "reset" = Some "1" in
  with_csrf req (fun () ->
      let* r =
        db.use (fun c -> Errand.Workflow.retry ~mode ~reset_history c id)
      in
      match r with
      | Error e -> db_error e
      | Ok `No_such_workflow -> no_workflow id
      | Ok `Still_running ->
          error `Conflict
            "Some of its tasks are still to finish: cancel it, or wait."
      | Ok (`Retried n) -> json (`Assoc [ ("retried", `Int n) ]))

(* ---------- the page and its files ---------- *)

let assets =
  [
    ("app.js", ("text/javascript", Assets.app_js));
    ("preact.js", ("text/javascript", Assets.preact_js));
    ("preact-hooks.js", ("text/javascript", Assets.preact_hooks_js));
    ("htm.js", ("text/javascript", Assets.htm_js));
    ("style.css", ("text/css", Assets.style_css));
  ]

let asset req =
  match List.assoc_opt (Dream.param req "file") assets with
  | None -> Dream.empty `Not_Found
  | Some (content_type, body) ->
      Dream.respond ~headers:[ ("Content-Type", content_type) ] body

(* The same page for every path: app.js reads the path and draws the list or
   a job. The session cookie and CSRF token are set here. *)
let shell base req =
  let a name = Printf.sprintf "%s/assets/%s" base name in
  (* In a <script> element, so no "<" in it: JSON can say it as \u003c. *)
  let import_map =
    `Assoc
      [
        ( "imports",
          `Assoc
            [
              ("preact", `String (a "preact.js"));
              ("preact/hooks", `String (a "preact-hooks.js"));
              ("htm", `String (a "htm.js"));
            ] );
      ]
    |> Yojson.Safe.to_string |> String.split_on_char '<'
    |> String.concat "\\u003c"
  in
  let attr = Dream.html_escape in
  Dream.html
    (Printf.sprintf
       {|<!doctype html>
<html lang="en">
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
<title>Jobs · errand</title>
<link rel="stylesheet" href="%s">
<script type="importmap">%s</script>
</head>
<body>
<main id="app" data-base="%s" data-csrf="%s"></main>
<script type="module" src="%s"></script>
</body>
</html>
|}
       (attr (a "style.css"))
       import_map (attr base)
       (attr (Dream.csrf_token req))
       (attr (a "app.js")))

let routes ?(prefix = "/") db =
  let base = normalize prefix in
  Dream.scope
    (if base = "" then "/" else base)
    []
    [
      Dream.get "/assets/:file" asset;
      Dream.get "/api/jobs" (list_jobs db);
      Dream.get "/api/jobs/:id" (get_job db);
      Dream.post "/api/jobs/:id/cancel" (change db Errand.Admin.cancel);
      Dream.post "/api/jobs/:id/retry" (change db Errand.Admin.retry);
      Dream.post "/api/queues/:queue/pause" (queue_change db Errand.Admin.pause);
      Dream.post "/api/queues/:queue/resume"
        (queue_change db Errand.Admin.resume);
      Dream.get "/api/workflows" (list_workflows db);
      Dream.get "/api/workflows/:wid" (get_workflow db);
      Dream.post "/api/workflows/:wid/cancel" (cancel_workflow db);
      Dream.post "/api/workflows/:wid/retry" (retry_workflow db);
      Dream.get "/workflows" (shell base);
      Dream.get "/workflows/:wid" (shell base);
      Dream.get "/" (shell base);
      Dream.get "/:id" (shell base);
    ]
