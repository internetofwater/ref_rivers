#' Test NHDPlusHR Heads and Outlets Against the NHDPlusHR Lookup
#'
#' Each active mainstem with an NHDPlusHR head and outlet is tested against
#' its own rows in `nhdphr_lookup.csv` on the NHDPlusHR network.
#'
#' Checks, by name in the returned table:
#' \describe{
#'   \item{hr_no_rows}{no lookup rows (subsumed by a larger river)}
#'   \item{hr_head_not_own, hr_outlet_not_own}{the flowline is not in the
#'     mainstem's own rows}
#'   \item{hr_not_one_path}{the own rows have more than one top or more than
#'     one bottom flowline}
#'   \item{hr_head_not_top}{an own row flows into the head}
#'   \item{hr_outlet_not_bottom}{the outlet flows to an own row}
#'   \item{hr_head_below_unassigned}{the upmain flowline above the head is on
#'     no mainstem and flows down main to the head (the rule
#'     [extend_hr_heads()] applies)}
#' }
#'
#' @param ms published-schema mainstems.
#' @param hr_lookup path to `nhdphr_lookup.csv`.
#' @param hr_net path to the NHDPlusHR network CSV.
#' @return data.frame with `uri` and `check`, one row per failure.
check_hr_lookup <- function(ms, hr_lookup, hr_net) {
  net <- build_hr_network(hr_net)
  has <- function(x) !is.na(x) & x != ""
  a <- sf::st_drop_geometry(ms)
  a <- a[!a$superseded & has(a$head_nhdplushr_id) & has(a$outlet_nhdplushr_id),
         c("uri", "head_nhdplushr_id", "outlet_nhdplushr_id")]
  hi <- match(a$head_nhdplushr_id, net$id)
  oi <- match(a$outlet_nhdplushr_id, net$id)

  lk <- data.table::fread(hr_lookup, colClasses = "character")
  li <- match(lk$nhdplushr_id, net$id)
  stopifnot(!anyNA(hi), !anyNA(oi), !anyNA(li))
  own <- rep(NA_character_, length(net$id))
  own[li] <- lk$uri

  # edges between two rows of one mainstem
  ie <- net$full_from != net$full_to &
    own[net$full_from] %in% lk$uri & own[net$full_from] == own[net$full_to]
  ie <- ie %in% TRUE
  into <- net$full_to[ie]
  outof <- net$full_from[ie]
  n_top <- tapply(!li %in% into, lk$uri, sum)
  n_bottom <- tapply(!li %in% outof, lk$uri, sum)

  rows <- a$uri %in% lk$uri
  head_own <- own[hi] %in% lk$uri & own[hi] == a$uri
  outlet_own <- own[oi] %in% lk$uri & own[oi] == a$uri
  up <- net$upsucc[hi]
  fails <- list(
    hr_no_rows = !rows,
    hr_head_not_own = rows & !head_own,
    hr_outlet_not_own = rows & !outlet_own,
    hr_not_one_path = rows & (n_top[a$uri] != 1L | n_bottom[a$uri] != 1L),
    hr_head_not_top = rows & head_own & hi %in% into,
    hr_outlet_not_bottom = rows & outlet_own & oi %in% outof,
    hr_head_below_unassigned = rows & !is.na(up) & is.na(own[up]) &
      net$succ[up] %in% hi & net$succ[up] == hi)
  do.call(rbind, lapply(names(fails), function(n)
    data.frame(uri = a$uri[fails[[n]] %in% TRUE], check = rep(n, sum(fails[[n]] %in% TRUE)))))
}

#' Test NHD Heads and Outlets Against the NHD Permid Lookup
#'
#' Each active mainstem with a `head_nhd_permid` is tested against its own
#' rows in `nhd_permid_lookup.csv`. The path checks use the 3DHP CONUS flow
#' network and skip mainstems with a row outside it (OCONUS mainstems and a
#' few CONUS ones); the count skipped is in a message.
#'
#' Checks, by name in the returned table:
#' \describe{
#'   \item{nhd_no_rows}{no lookup rows}
#'   \item{nhd_outlet_blank}{lookup rows and a blank `outlet_nhd_permid`}
#'   \item{nhd_head_not_own, nhd_outlet_not_own}{the flowline is not in the
#'     mainstem's own rows}
#'   \item{nhd_not_one_path}{the own rows have more than one top or more than
#'     one bottom flowline}
#'   \item{nhd_head_not_top}{an own row flows into the head}
#'   \item{nhd_outlet_not_bottom}{the outlet flows to an own row}
#' }
#'
#' @param ms published-schema mainstems.
#' @param permid_lookup path to `nhd_permid_lookup.csv`.
#' @param conus_network path to `nhd_3dhp_conus_flownetwork.csv`.
#' @return data.frame with `uri` and `check`, one row per failure.
check_nhd_lookup <- function(ms, permid_lookup, conus_network) {
  has <- function(x) !is.na(x) & x != ""
  a <- sf::st_drop_geometry(ms)
  a <- a[!a$superseded & has(a$head_nhd_permid), c("uri", "head_nhd_permid", "outlet_nhd_permid")]
  lk <- data.table::fread(permid_lookup, colClasses = "character", select = c("uri", "nhd_permid"))
  p <- norm_pid(lk$nhd_permid)
  hi <- match(norm_pid(a$head_nhd_permid), p)
  oi <- match(norm_pid(a$outlet_nhd_permid), p)

  fn <- data.table::fread(conus_network, colClasses = "character",
                          select = c("from_permanent_identifier", "to_permanent_identifier"))
  f <- match(norm_pid(fn$from_permanent_identifier), p)
  t <- match(norm_pid(fn$to_permanent_identifier), p)
  rm(fn)
  in_net <- seq_along(p) %in% c(f, t)
  ie <- !is.na(f) & !is.na(t) & f != t
  ie[ie] <- lk$uri[f[ie]] == lk$uri[t[ie]]
  into <- t[ie]
  outof <- f[ie]
  count <- function(x) { r <- rowsum(as.integer(x), lk$uri); stats::setNames(r[, 1], rownames(r)) }
  n_top <- count(!seq_along(p) %in% into)
  n_bottom <- count(!seq_along(p) %in% outof)
  tested <- count(!in_net)[a$uri] %in% 0L

  rows <- a$uri %in% lk$uri
  head_own <- !is.na(hi) & lk$uri[hi] == a$uri
  outlet_own <- !is.na(oi) & lk$uri[oi] == a$uri
  message("check_nhd_lookup: ", sum(rows & !tested),
          " mainstems with a row outside the CONUS network, path checks skipped")
  fails <- list(
    nhd_no_rows = !rows,
    nhd_outlet_blank = rows & !has(a$outlet_nhd_permid),
    nhd_head_not_own = rows & !head_own,
    nhd_outlet_not_own = rows & has(a$outlet_nhd_permid) & !outlet_own,
    nhd_not_one_path = tested & (n_top[a$uri] != 1L | n_bottom[a$uri] != 1L),
    nhd_head_not_top = tested & head_own & hi %in% into,
    nhd_outlet_not_bottom = tested & outlet_own & oi %in% outof)
  do.call(rbind, lapply(names(fails), function(n)
    data.frame(uri = a$uri[fails[[n]] %in% TRUE], check = rep(n, sum(fails[[n]] %in% TRUE)))))
}

#' Validate Lookups Against the Accepted Exceptions
#'
#' Runs the per-system consistency checks and stops on any failure that is
#' not in the exception file. An exception that no longer fails is counted in
#' a message.
#'
#' @param ms published-schema mainstems.
#' @param hr_lookup path to `nhdphr_lookup.csv`.
#' @param hr_net path to the NHDPlusHR network CSV.
#' @param permid_lookup path to `nhd_permid_lookup.csv`.
#' @param conus_network path to `nhd_3dhp_conus_flownetwork.csv`.
#' @param exceptions path to a CSV with `uri` and `check`, the failures
#'   accepted at release.
#' @return count of failures per check.
validate_lookups <- function(ms, hr_lookup, hr_net, permid_lookup, conus_network, exceptions) {
  fails <- rbind(check_hr_lookup(ms, hr_lookup, hr_net),
                 check_nhd_lookup(ms, permid_lookup, conus_network))
  ex <- data.table::fread(exceptions, colClasses = "character")
  new <- fails[!paste(fails$uri, fails$check) %in% paste(ex$uri, ex$check), ]
  stale <- sum(!paste(ex$uri, ex$check) %in% paste(fails$uri, fails$check))
  if (stale) message("validate_lookups: ", stale, " exceptions no longer fail")
  if (nrow(new))
    stop("validate_lookups: ", nrow(new), " failures not in ", exceptions, ": ",
         paste(utils::capture.output(print(table(new$check))), collapse = "\n"),
         "\nfirst: ", paste(utils::head(new$uri, 5), collapse = ", "), call. = FALSE)
  table(fails$check)
}
