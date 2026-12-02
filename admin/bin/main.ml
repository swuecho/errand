(* errand-admin: the jobs page on its own.

     DATABASE_URL=postgresql://user:pass@localhost/db errand-admin

   It has no login, so it listens on 127.0.0.1 only unless ERRAND_ADMIN_INTERFACE
   says otherwise. PORT is 8080 by default. *)

let () =
  let url =
    match Sys.getenv_opt "DATABASE_URL" with
    | Some url -> url
    | None ->
        prerr_endline "errand-admin: set DATABASE_URL to a PostgreSQL database";
        exit 2
  in
  let interface =
    Option.value (Sys.getenv_opt "ERRAND_ADMIN_INTERFACE") ~default:"127.0.0.1"
  in
  let port =
    match Option.map int_of_string_opt (Sys.getenv_opt "PORT") with
    | None -> 8080
    | Some (Some p) -> p
    | Some None ->
        prerr_endline "errand-admin: PORT is not a number";
        exit 2
  in
  match
    Caqti_lwt_unix.connect_pool
      ~pool_config:(Caqti_pool_config.create ~max_size:4 ())
      (Uri.of_string url)
  with
  | Error e ->
      prerr_endline ("errand-admin: " ^ Caqti_error.show e);
      exit 1
  | Ok pool ->
      let db = { Errand.use = (fun f -> Caqti_lwt_unix.Pool.use f pool) } in
      Dream.run ~interface ~port @@ Dream.logger @@ Dream.memory_sessions
      @@ Dream.router [ Errand_admin.routes db ]
