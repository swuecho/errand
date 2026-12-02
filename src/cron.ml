(* Five-field cron expressions, in UTC: minute hour day-of-month month
   day-of-week. Each field is [*], a number, a range [a-b], a step [*/n] or
   [a-b/n], or a comma-separated list of those. *)

type t = {
  minute : bool array; (* 0-59 *)
  hour : bool array; (* 0-23 *)
  day : bool array; (* 1-31 *)
  month : bool array; (* 1-12 *)
  weekday : bool array; (* 0-6, Sunday is 0 *)
  any_day : bool; (* the day-of-month field is [*] *)
  any_weekday : bool;
}

let field ~name ~lo ~hi text =
  let set = Array.make (hi + 1) false in
  let number s =
    match int_of_string_opt s with
    | Some n when n >= lo && n <= hi -> Ok n
    | _ ->
        Error
          (Printf.sprintf "%s: %S is not a number from %d to %d" name s lo hi)
  in
  let ( let* ) = Result.bind in
  let part p =
    let range, step_opt =
      match String.split_on_char '/' p with
      | [ r; s ] -> (r, Some s)
      | _ -> (p, None)
    in
    let* step =
      match step_opt with
      | None -> Ok 1
      | Some s -> (
          match int_of_string_opt s with
          | Some n when n >= 1 -> Ok n
          | _ -> Error (Printf.sprintf "%s: %S is not a step" name s))
    in
    let* a, b =
      match String.split_on_char '-' range with
      | [ "*" ] -> Ok (lo, hi)
      | [ a ] ->
          let* a = number a in
          (* 5/15 is from 5 on, every 15; 5/1 is from 5 on, every 1. *)
          Ok (a, if Option.is_some step_opt then hi else a)
      | [ a; b ] ->
          let* a = number a in
          let* b = number b in
          if a <= b then Ok (a, b)
          else Error (Printf.sprintf "%s: %S goes backwards" name range)
      | _ -> Error (Printf.sprintf "%s: %S is not a range" name range)
    in
    let rec mark i =
      if i <= b then (
        set.(i) <- true;
        mark (i + step))
    in
    mark a;
    Ok ()
  in
  let* () =
    List.fold_left
      (fun acc p -> Result.bind acc (fun () -> part p))
      (Ok ())
      (String.split_on_char ',' text)
  in
  Ok set

let parse text =
  let ( let* ) = Result.bind in
  let fields =
    String.trim text
    |> String.map (function '\t' -> ' ' | c -> c)
    |> String.split_on_char ' '
    |> List.filter (( <> ) "")
  in
  match fields with
  | [ mi; ho; da; mo; we ] ->
      let* minute = field ~name:"minute" ~lo:0 ~hi:59 mi in
      let* hour = field ~name:"hour" ~lo:0 ~hi:23 ho in
      let* day = field ~name:"day" ~lo:1 ~hi:31 da in
      let* month = field ~name:"month" ~lo:1 ~hi:12 mo in
      (* 7 is Sunday too. *)
      let* weekday = field ~name:"weekday" ~lo:0 ~hi:7 we in
      if weekday.(7) then weekday.(0) <- true;
      Ok
        {
          minute;
          hour;
          day;
          month;
          weekday;
          any_day = da = "*";
          any_weekday = we = "*";
        }
  | _ ->
      Error
        (Printf.sprintf
           "%S: a schedule has five fields: minute hour day month weekday" text)

(* As cron does: when both the day of the month and the weekday are given,
   either one matching is enough. *)
let matches t (tm : Unix.tm) =
  t.minute.(tm.tm_min) && t.hour.(tm.tm_hour)
  && t.month.(tm.tm_mon + 1)
  &&
  let day = t.day.(tm.tm_mday) and weekday = t.weekday.(tm.tm_wday) in
  if t.any_day || t.any_weekday then day && weekday else day || weekday
