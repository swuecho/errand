(lang dune 3.0)

(name errand)

(generate_opam_files true)

(authors "Hao Wu")

(maintainers "Hao Wu")

(package
 (name errand)
 (synopsis "Background jobs on PostgreSQL")
 (description
  "Jobs are rows in a table: enqueued on your own connection, so in your own transaction, and run by any number of worker processes, with retries, schedules, recurring jobs, workflows and recovery from a lost worker. Needs PostgreSQL, Caqti and Lwt, and a CEL evaluator for workflow conditions.")
 (depends
  (ocaml (>= 4.14))
  dune
  (caqti (>= 2.0))
  (caqti-lwt (>= 2.0))
  (lwt (>= 5.6))
  logs
  (postgresql (>= 5.4.0))
  cel
  (yojson (>= 2.0))
  (caqti-driver-postgresql :with-test)
  (alcotest :with-test)))

(package
 (name errand-admin)
 (synopsis "A web page for errand's jobs, on Dream")
 (description
  "Shows how many jobs there are of each queue and state, lists the newest, and cancels or retries one. Mount it in your Dream app behind your own login, or run the errand-admin program against a database.")
 (depends
  (errand (= :version))
  (dream (>= 1.0.0~alpha8))
  (yojson (>= 2.0))
  (caqti (>= 2.0))
  (caqti-lwt (>= 2.0))
  (lwt (>= 5.6))
  caqti-driver-postgresql
  uri
  (alcotest :with-test)))

(package
 (name errand-cli)
 (synopsis "A command line for errand's job tables")
 (description
  "The errand program: how many jobs there are in each queue and state, the newest, one job with its errors; cancels and retries jobs, pauses and resumes queues, looks after workflows, and makes or updates the tables.")
 (depends
  (errand (= :version))
  (cmdliner (>= 1.1.0))
  (caqti (>= 2.0))
  (caqti-lwt (>= 2.0))
  caqti-driver-postgresql
  (lwt (>= 5.6))
  (yojson (>= 2.0))
  uri
  (alcotest :with-test)))
