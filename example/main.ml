(* A worker and something that gives it work, in one program.

     DATABASE_URL=postgresql://user:pass@localhost/db dune exec ./example/main.exe

   It creates the tables, enqueues a few jobs, runs them, and stops on
   Ctrl-C. Run two at once to see them share the work. *)

open Lwt.Infix

(* A kind of job: greet someone, by name. The argument is stored as it is.
   This much is all that the code enqueuing it needs. *)
let greet =
  Errand.kind "greet" ~queue:"mail" ~max_attempts:3 ~encode:Fun.id
    ~decode:Result.ok

(* What a worker does for it. *)
let greet_handler =
  Errand.handle greet (fun ctx name ->
      (* The first greeting of Bob fails, to show a retry. *)
      if name = "Bob" && ctx.attempt = 1 then
        Lwt.return_error (`Retry "Bob wasn't in")
      else
        Lwt_unix.sleep 0.3 >|= fun () ->
        Printf.printf "Hello, %s (job %d, attempt %d)\n%!" name ctx.id
          ctx.attempt;
        Ok ())

(* Another, on a schedule: no argument. *)
let tidy = Errand.kind "tidy" ~encode:(fun () -> "") ~decode:(fun _ -> Ok ())

let tidy_handler =
  Errand.handle tidy (fun _ () ->
      print_endline "Tidied up.";
      Lwt.return_ok ())

let main () =
  let url =
    match Sys.getenv_opt "DATABASE_URL" with
    | Some url -> url
    | None -> failwith "set DATABASE_URL to a PostgreSQL database"
  in
  match Caqti_lwt_unix.connect_pool (Uri.of_string url) with
  | Error e -> failwith (Caqti_error.show e)
  | Ok pool -> (
      let db = { Errand.use = (fun f -> Caqti_lwt_unix.Pool.use f pool) } in
      let ( let* ) = Lwt_result.bind in
      db.use (fun c ->
          let* () = Errand.install c in
          (* Where a real program would write its own rows too, in one
             transaction with the jobs. *)
          let* _ = Errand.enqueue c greet "Ann" in
          let* _ = Errand.enqueue c greet "Bob" in
          let* _ = Errand.enqueue ~delay:3. c greet "Cy, a little later" in
          Lwt.return_ok ())
      >>= function
      | Error e -> failwith (Caqti_error.show e)
      | Ok () ->
          let worker =
            Errand.Worker.create
              ~queues:[ ("mail", 2); ("default", 1) ]
              ~periodic:
                [ Errand.periodic ~name:"tidy" ~cron:"* * * * *" tidy () ]
              db
              [ greet_handler; tidy_handler ]
          in
          (* Ctrl-C: finish what is running, then leave. *)
          let stop _ = Lwt.async (fun () -> Errand.Worker.stop worker) in
          ignore (Lwt_unix.on_signal Sys.sigint stop);
          ignore (Lwt_unix.on_signal Sys.sigterm stop);
          print_endline "Working. Ctrl-C to stop.";
          Errand.Worker.run worker)

let () =
  Logs.set_reporter (Logs.format_reporter ());
  Logs.Src.set_level Errand.src (Some Logs.Info);
  Lwt_main.run (main ())
