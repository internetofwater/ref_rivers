# library(dplyr)
# library(sf)
# library(targets)
# tar_load(mainstems)
# tar_load(raw_mainstems)
# tar_load(enhd_v3)
# tar_load(hr_net)

#' write lookup tables for source networks
#'
#' @description writes lookups between mainstem id and various identifier systems.
#'
#' The NHDPlusV2 lookup is built by matching each mainstem to its eNHD levelpath
#' (see [get_v2_lookup()]).
#'
#' The NHDPlusHR lookup is built by navigating the full NHDPlusHR network
#' (`hr_net`) from each mainstem's head to its outlet. Two tiers are used per
#' mainstem: a cheap walk along the primary-downstream ("downmain") spine, and,
#' only when the outlet is not reached that way, a full-network trace. Mainstems
#' are assigned in streamlevel order (larger rivers first, ties broken by
#' levelpath) so that where paths overlap the larger river claims the flowline.
#' See [build_hr_network()] and [assign_hr_mainstems()].
#'
#' This function is mostly about its side effect (writing lookup tables).
#'
#' Outputs:
#' out/nhdphr_lookup.csv
#' out/nhdpv2_lookup.csv
#' out/nhd_permid_lookup.csv
#'
#' Mainstems with no NHDPlusV2 and no NHDPlusHR representation (OCONUS
#' mainstems) are left out of the v2 and HR
#' crosswalks and resolve through the NHD permanent identifier lookup instead.
#'
#' @param mainstems sf data.frame from workflow (cleaned mainstems)
#' @param raw_mainstems sf data.frame from workflow carrying `level` (streamlevel)
#'   and `lp_mainstem_v3` used to order HR assignment
#' @param enhd_v3 path to parquet containing enhd v3 network
#' @param hr_net path to csv with the NHDPlusHR flow network
#' @param oconus_lookup data.frame from [build_nhd_permid_lookup()] with
#'   `uri`, `nhd_permid`, `id3dhp` for the OCONUS mainstems
#' @param conus_lookup path to `nhd_3dhp_mainstem_lookup.csv` from
#'   3dhp_mainstem_ids v1.3 (`id3dhp`, `nhd_permid`, `ref_mainstem_uri`), CONUS
#' @param gl_members,gl_members_v2,gl_ids paths to the Great Lakes NHDPlusHR
#'   and NHDPlusV2 membership files and id table (see [update_great_lakes()])
#'
write_lookups <- function(mainstems, raw_mainstems, enhd_v3, hr_net,
                          oconus_lookup, conus_lookup,
                          gl_members, gl_members_v2, gl_ids) {
  enhd <- arrow::read_parquet(enhd_v3)

  # streamlevel + levelpath for precedence ordering of the HR crosswalk.
  # these are dropped from the cleaned mainstems schema, so pull from raw.
  ord <- sf::st_drop_geometry(raw_mainstems) |>
    dplyr::select(uri, level, lp_mainstem_v3) |>
    dplyr::distinct()

  # only interested in current mainstems
  mainstems <- dplyr::filter(mainstems, !superseded)

  # NHD permanent identifier lookup: CONUS rows from 3dhp_mainstem_ids v1.3,
  # OCONUS rows built here for mainstems with no NHDPlus representation
  nhd_only <- mainstems$head_nhdpv2_COMID == "" & mainstems$head_nhdplushr_id == "" &
    mainstems$head_nhd_permid != ""
  stopifnot(setequal(oconus_lookup$uri, mainstems$uri[nhd_only]))
  # OCONUS heads and outlets must be spelled as in the release membership
  stopifnot(all(mainstems$head_nhd_permid[nhd_only] %in% oconus_lookup$nhd_permid),
            all(mainstems$outlet_nhd_permid[nhd_only] %in% oconus_lookup$nhd_permid))

  conus <- data.table::fread(conus_lookup, colClasses = "character", na.strings = "")
  conus <- data.frame(uri = conus$ref_mainstem_uri, nhd_permid = conus$nhd_permid,
                      id3dhp = conus$id3dhp)
  conus <- great_lakes_permid_lookup(conus, hr_net, gl_members, gl_ids)
  permid_out <- rbind(conus, oconus_lookup[, c("uri", "nhd_permid", "id3dhp")])
  stopifnot(!anyNA(permid_out), !any(duplicated(permid_out$nhd_permid)),
            !any(duplicated(permid_out$id3dhp)))
  stopifnot(all(permid_out$uri %in% mainstems$uri))
  # every mainstem with an NHD head is present with its head in its own rows.
  # CONUS outlet_nhd_permid is not checked: about 600 sit on a neighbouring
  # mainstem's flowline.
  # Great Lakes channels that head on a flowline the 3DHP lookup does not
  # hold are exempt.
  gl_v2 <- great_lakes_v2_lookup(gl_members_v2, gl_ids)
  has_head <- mainstems$head_nhd_permid != "" &
    !(mainstems$uri %in% gl_v2$uri &
        !norm_pid(mainstems$head_nhd_permid) %in% norm_pid(permid_out$nhd_permid))
  stopifnot(all(paste(mainstems$uri, norm_pid(mainstems$head_nhd_permid))[has_head] %in%
                  paste(permid_out$uri, norm_pid(permid_out$nhd_permid))))

  mainstems <- mainstems[!nhd_only, ]

  # the Great Lakes mainstems share NHDPlusV2 level paths; their rows come
  # from the reviewed membership, not the level path join
  v2_out <- rbind(get_v2_lookup(mainstems[!mainstems$uri %in% gl_v2$uri, ], enhd), gl_v2)
  stopifnot(!any(duplicated(v2_out$comid)))

  #### HR
  hr_in <- sf::st_drop_geometry(mainstems) |>
    dplyr::select(uri, head_nhdplushr_id, outlet_nhdplushr_id) |>
    dplyr::distinct() |>
    dplyr::left_join(ord, by = "uri")

  # levelpath is always present. a small number of mainstems may lack
  # streamlevel; these sort last (arrange puts NA level last) with levelpath
  # breaking ties, per the levelpath fallback.
  # Great Lakes channels minted outside the level path machinery are the
  # largest rivers on their paths: first in precedence
  minted <- !hr_in$uri %in% ord$uri
  stopifnot(all(hr_in$uri[minted] %in% gl_v2$uri))
  hr_in$level[minted] <- 1L
  hr_in$lp_mainstem_v3[minted] <- 0
  stopifnot(!any(is.na(hr_in$lp_mainstem_v3)))
  stopifnot(mean(is.na(hr_in$level)) < 0.01)

  # mainstems that actually reference the HR network
  ms_with_hr <- dplyr::filter(
    hr_in,
    !is.na(head_nhdplushr_id), head_nhdplushr_id != "",
    !is.na(outlet_nhdplushr_id), outlet_nhdplushr_id != ""
  )

  net <- build_hr_network(hr_net)

  hr_out <- assign_hr_mainstems(ms_with_hr, net)

  # Some mainstems have an HR footprint fully contained within a higher-
  # precedence mainstem's path -- many are degenerate single-flowline mainstems
  # (head == outlet). A flowline belongs to one mainstem, so these get no
  # exclusive HR flowline and are left out of the HR crosswalk; they resolve via
  # the v2 lookup where present.
  hr_subsumed <- setdiff(ms_with_hr$uri, hr_out$uri)
  message("write_lookups: ", length(hr_subsumed),
          " HR mainstems subsumed by higher-precedence mainstems (left out of HR)")
  stopifnot(length(hr_subsumed) < 500L)

  # crosswalk invariants
  stopifnot(!any(duplicated(hr_out$nhdplushr_id)))
  stopifnot(!any(is.na(hr_out$nhdplushr_id)))
  stopifnot(!any(is.na(hr_out$uri)))

  # every mainstem resolves via the hr or v2 lookup, or is subsumed in HR
  stopifnot(all(mainstems$uri %in% c(hr_out$uri, v2_out$uri) |
                mainstems$uri %in% hr_subsumed))

  readr::write_csv(v2_out, "out/nhdpv2_lookup.csv")
  readr::write_csv(hr_out, "out/nhdphr_lookup.csv")
  readr::write_csv(permid_out, "out/nhd_permid_lookup.csv")

  "out/nhdpv2_lookup.csv"
}

#' Build NHDPlusV2 COMID-to-mainstem lookup
#'
#' Joins mainstems to the eNHD network via levelpath to map COMIDs to mainstem URIs.
#'
#' @param mainstems sf data.frame of active mainstems
#' @param enhd data.frame eNHD v3 network with comid and levelpathi columns
#' @return data.frame with `uri` and `comid` columns
#' @keywords internal
get_v2_lookup <- function(mainstems, enhd) {
  # Seed our output with all the mainstems that are relevant
  v2_out <- sf::st_drop_geometry(mainstems) |>
    select(uri, head_nhdpv2_COMID, outlet_nhdpv2_COMID) |>
    mutate(head_nhdpv2_COMID = as.numeric(gsub("https://geoconnex.us/nhdplusv2/comid/",
                                               "",
                                               head_nhdpv2_COMID)),
           outlet_nhdpv2_COMID = as.numeric(gsub("https://geoconnex.us/nhdplusv2/comid/",
                                               "",
                                               outlet_nhdpv2_COMID))) |>
    left_join(distinct(select(enhd, comid, levelpathi)), # first join head comid to get levelpath
              by = c("head_nhdpv2_COMID" = "comid")) |>
    left_join(distinct(select(enhd, comid, levelpathi)), # now join by levelpath to get all comids
              by = "levelpathi")

  # group and check that we have the outlet in here
  v2_out <- group_by(v2_out, levelpathi) |>
    mutate(outlet_check = any(comid == outlet_nhdpv2_COMID))

  if(sum(is.na(v2_out$outlet_check) > 150)) stop("only a small number of mainstems should not have nhdplusv2 outlets")

  # outlet_check can be NA or TRUE
  if(!all(is.na(v2_out$outlet_check) | v2_out$outlet_check)) stop("all levelpaths should have the outlet in them")

  v2_out <- select(ungroup(v2_out), uri, comid) |>
    distinct() |>
    filter(!is.na(comid))

  stopifnot(!any(duplicated(v2_out$comid)))

  v2_out
}

#' Build the NHDPlusHR navigation network
#'
#' Reads the NHDPlusHR flow network and returns the pieces needed to trace
#' mainstems: a common id universe, the per-id primary-downstream ("downmain")
#' successor and primary-upstream ("upmain") predecessor (both dendritic spines
#' used for the fast traces), the full set of downstream edges (used for the
#' fallback trace), and the permanent id lookup.
#'
#' @param hr_net_path path to the NHDPlusHR network csv
#'   (columns id, permid, toid, upmain, downmain)
#' @return list with `id` (character universe), `permid` (aligned to `id`),
#'   `succ` (integer downmain-successor index, NA at terminals),
#'   `upsucc` (integer upmain-predecessor index, NA at headwaters), and
#'   `full_from`/`full_to` (integer index pairs for all downstream edges)
#' @keywords internal
build_hr_network <- function(hr_net_path) {
  hr_net <- readr::read_csv(hr_net_path, col_types = "cccll")

  # universe of all HR flowline ids
  id <- unique(hr_net$id)

  # permid per id (one row per id)
  pm <- hr_net[!duplicated(hr_net$id), c("id", "permid")]
  permid <- pm$permid[match(id, pm$id)]

  # downmain spine: the single primary-downstream successor per id
  dm <- hr_net[!is.na(hr_net$downmain) & hr_net$downmain, c("id", "toid")]
  stopifnot(!any(duplicated(dm$id)))         # downmain out-degree must be <= 1
  succ <- rep(NA_integer_, length(id))
  succ[match(dm$id, id)] <- match(dm$toid, id)

  # upmain spine: the single primary-upstream predecessor per id
  um <- hr_net[!is.na(hr_net$upmain) & hr_net$upmain & !is.na(hr_net$toid),
               c("id", "toid")]
  stopifnot(!any(duplicated(um$toid)))       # upmain in-degree must be <= 1
  upsucc <- rep(NA_integer_, length(id))
  upsucc[match(um$toid, id)] <- match(um$id, id)

  # full downstream edge list (integer index pairs) for the fallback trace
  fe <- hr_net[!is.na(hr_net$toid), c("id", "toid")]
  full_from <- match(fe$id, id)
  full_to <- match(fe$toid, id)
  keep <- !is.na(full_from) & !is.na(full_to)

  list(id = id,
       permid = permid,
       succ = succ,
       upsucc = upsucc,
       full_from = full_from[keep],
       full_to = full_to[keep])
}

#' Lockstep spine trace: does each mainstem reach its target?
#'
#' Advances all requested mainstems one spine step per round in parallel and
#' reports which reach their target before running off the spine.
#'
#' @param start,target integer per-mainstem start and target node indices
#' @param step integer per-node successor index (a spine: `succ` or `upsucc`)
#' @param which_ms integer indices of the mainstems to trace
#' @return logical vector (length of `start`), TRUE where the target was reached
#' @keywords internal
lockstep_reach <- function(start, target, step, which_ms, max_rounds = 200000L) {
  cur <- start
  act <- which_ms
  reached <- logical(length(start))
  r <- 0L
  while (length(act) && r < max_rounds) {
    r <- r + 1L
    hit <- cur[act] == target[act]
    reached[act[hit]] <- TRUE
    adv <- act[!hit]
    nx <- step[cur[adv]]
    cur[adv] <- nx
    act <- adv[!is.na(nx)]
  }
  reached
}

#' Lockstep spine trace: collect visited (node, rank) pairs
#'
#' Like [lockstep_reach()] but records every visited node with the tracing
#' mainstem's precedence rank. Only pass mainstems known to reach their target
#' (so no off-spine overshoot is recorded).
#'
#' @param start,target integer per-mainstem start and target node indices
#' @param step integer per-node successor index
#' @param ranks integer per-mainstem precedence rank
#' @param which_ms integer indices of the mainstems to trace
#' @return list with integer `node` and `rank` vectors
#' @keywords internal
lockstep_collect <- function(start, target, step, ranks, which_ms,
                             max_rounds = 200000L) {
  cur <- start
  act <- which_ms
  ev_node <- vector("list", 0L)
  ev_rank <- vector("list", 0L)
  r <- 0L
  while (length(act) && r < max_rounds) {
    r <- r + 1L
    nod <- cur[act]
    ev_node[[r]] <- nod
    ev_rank[[r]] <- ranks[act]
    hit <- nod == target[act]
    adv <- act[!hit]
    nx <- step[cur[adv]]
    cur[adv] <- nx
    act <- adv[!is.na(nx)]
  }
  list(node = unlist(ev_node, use.names = FALSE),
       rank = unlist(ev_rank, use.names = FALSE))
}

#' Assign mainstem URIs to NHDPlusHR flowlines by head-to-outlet navigation
#'
#' Traces each mainstem from head to outlet and assigns its URI to every
#' flowline on that path. Mainstems are processed in streamlevel order (smaller
#' `level` first, ties broken by smaller `lp_mainstem_v3`); a flowline is kept
#' by the highest-precedence (smallest rank) mainstem covering it, so where a
#' tributary's path overlaps a larger receiving river the larger river keeps the
#' shared flowlines.
#'
#' Three trace tiers, each vectorized where it matters:
#' \enumerate{
#'   \item downmain-from-head lockstep (resolves ~99% of mainstems);
#'   \item upmain-from-outlet lockstep, run only for tier-1 misses;
#'   \item a bounded downstream breadth-first search over the full network for
#'     the few mainstems whose head and outlet are connected only off both
#'     spines (e.g. across divergences).
#' }
#'
#' @param ms_with_hr data.frame with `uri`, `head_nhdplushr_id`,
#'   `outlet_nhdplushr_id`, `level`, `lp_mainstem_v3`
#' @param net list from [build_hr_network()]
#' @return data.frame with `uri`, `nhdplushr_permid`, `nhdplushr_id`
#' @keywords internal
assign_hr_mainstems <- function(ms_with_hr, net) {
  N <- length(net$id)

  # precedence order: larger rivers (smaller streamlevel) first, then levelpath.
  # after this sort a mainstem's row index *is* its precedence rank (1 = best).
  ms <- dplyr::arrange(ms_with_hr, level, lp_mainstem_v3)
  M <- nrow(ms)
  ranks <- seq_len(M)

  head_i <- match(ms$head_nhdplushr_id, net$id)
  out_i  <- match(ms$outlet_nhdplushr_id, net$id)
  stopifnot(!any(is.na(head_i)))   # coverage of head/outlet ids in hr_net is
  stopifnot(!any(is.na(out_i)))    # expected to be complete

  # --- Tier 1: downmain-from-head ---
  reached_dm <- lockstep_reach(head_i, out_i, net$succ, ranks)
  ev1 <- lockstep_collect(head_i, out_i, net$succ, ranks, which(reached_dm))
  miss1 <- which(!reached_dm)
  message("HR assign: tier-1 (downmain) reached ", sum(reached_dm),
          " / ", M, " ; ", length(miss1), " misses")

  # --- Tier 2: upmain-from-outlet, only for tier-1 misses ---
  ev2 <- list(node = integer(0), rank = integer(0))
  reached_um <- logical(M)
  if (length(miss1)) {
    reached_um <- lockstep_reach(out_i, head_i, net$upsucc, miss1)
    um_ok <- which(reached_um)
    ev2 <- lockstep_collect(out_i, head_i, net$upsucc, ranks, um_ok)
    message("HR assign: tier-2 (upmain) recovered ", length(um_ok),
            " of ", length(miss1), " misses")
  }
  miss2 <- setdiff(miss1, which(reached_um))

  # reduce tier-1 + tier-2 visits to one owner per node, keeping smallest rank
  en <- c(ev1$node, ev2$node)
  ek <- c(ev1$rank, ev2$rank)
  o <- order(en, ek)
  en <- en[o]; ek <- ek[o]
  first <- !duplicated(en)
  owner <- rep(NA_integer_, N)     # stores precedence rank; NA = unclaimed
  owner[en[first]] <- ek[first]

  # --- Tier 3: bounded full-network BFS for the remainder ---
  if (length(miss2)) {
    stopifnot(length(miss2) < 20000L)   # a large remainder means something changed
    message("HR assign: tier-3 (full BFS) for ", length(miss2), " mainstems")

    # CSR successors over the full network (built once, only when needed)
    outdeg <- tabulate(net$full_from, nbins = N)
    ord <- order(net$full_from)
    succ_arr <- net$full_to[ord]
    s_end <- cumsum(outdeg)
    s_start <- s_end - outdeg + 1L

    # reused, generation-stamped scratch (modified in place; kept local so R
    # does not copy the length-N vectors on each update)
    mark <- integer(N)
    par  <- integer(N)
    gen  <- 0L
    BFS_CAP <- 200000L
    unresolved <- integer(0)

    for (k in miss2) {
      gen <- gen + 1L
      s <- head_i[k]; t <- out_i[k]
      mark[s] <- gen; par[s] <- 0L
      frontier <- s
      visited <- 0L
      found <- (s == t)
      while (!found && length(frontier)) {
        f <- frontier[outdeg[frontier] > 0L]
        if (!length(f)) break
        d <- outdeg[f]
        idx <- rep.int(s_start[f], d) + sequence(d) - 1L
        nb <- succ_arr[idx]
        src <- rep.int(f, d)
        newn <- mark[nb] != gen
        nb <- nb[newn]; src <- src[newn]
        if (!length(nb)) break
        dup <- !duplicated(nb)
        nb <- nb[dup]; src <- src[dup]
        mark[nb] <- gen
        par[nb] <- src
        visited <- visited + length(nb)
        if (mark[t] == gen) { found <- TRUE; break }
        if (visited > BFS_CAP) break
        frontier <- nb
      }
      if (!found) { unresolved <- c(unresolved, k); next }

      # reconstruct outlet -> head and claim with precedence
      path <- integer(0); v <- t
      repeat {
        path <- c(path, v)
        if (v == s) break
        v <- par[v]
        if (v == 0L) break
      }
      cur_owner <- owner[path]
      take <- path[is.na(cur_owner) | cur_owner > k]
      owner[take] <- k
    }

    if (length(unresolved))
      stop(length(unresolved), " mainstems have no head-to-outlet path in hr_net")
  }

  keep2 <- which(!is.na(owner))
  data.frame(
    uri = ms$uri[owner[keep2]],
    nhdplushr_permid = net$permid[keep2],
    nhdplushr_id = net$id[keep2],
    stringsAsFactors = FALSE
  )
}

#' Move Listed NHDPlusHR Outlets Down to the Confluence
#'
#' Sets `outlet_nhdplushr_id` for the mainstems in a review file, so the
#' head-to-outlet trace takes the flowlines between the published outlet and
#' the next mainstem. Stops if a listed mainstem's outlet is not the one the
#' file was written against.
#'
#' @param ms published-schema mainstems.
#' @param file csv with `uri`, `was_outlet_nhdplushr_id`, `outlet_nhdplushr_id`.
#' @return `ms` with `outlet_nhdplushr_id` replaced on the listed rows.
extend_hr_outlets <- function(ms, file) {
  x <- readr::read_csv(file, col_types = "ccc")
  i <- match(x$uri, ms$uri)
  stopifnot(!is.na(i), !ms$superseded[i],
            ms$outlet_nhdplushr_id[i] == x$was_outlet_nhdplushr_id)
  ms$outlet_nhdplushr_id[i] <- x$outlet_nhdplushr_id
  ms
}

#' Move NHDPlusHR Heads Up an Unassigned Main Path
#'
#' Where the NHDPlusHR main path (upmain) continues above a mainstem's
#' `head_nhdplushr_id` and the flowlines above are on no mainstem's
#' head-to-outlet trace, the head moves up to the highest of them. The walk
#' stops at an HR headwater or below a flowline another trace holds, so no
#' flowline changes mainstem. Rows registered on their NHDPlusHR head (no
#' NHDPlusV2 head) and the Great Lakes mainstems keep their head.
#'
#' @param ms published-schema mainstems.
#' @param hr_net path to the NHDPlusHR network CSV.
#' @param gl_ids path to the Great Lakes id table (see [update_great_lakes()]).
#' @return `ms` with `head_nhdplushr_id` moved where the HR main path continues.
extend_hr_heads <- function(ms, hr_net, gl_ids) {
  gl <- paste0("https://geoconnex.us/ref/mainstems/",
               readr::read_csv(gl_ids, col_types = "ici")$mainstem)
  net <- build_hr_network(hr_net)
  has <- function(x) !is.na(x) & x != ""
  act <- !ms$superseded & has(ms$head_nhdplushr_id) & has(ms$outlet_nhdplushr_id)

  # the set of flowlines some trace holds does not depend on precedence
  tr <- sf::st_drop_geometry(ms)[act, c("uri", "head_nhdplushr_id", "outlet_nhdplushr_id")]
  tr$level <- 1L
  tr$lp_mainstem_v3 <- 0
  held <- logical(length(net$id))
  held[match(assign_hr_mainstems(tr, net)$nhdplushr_id, net$id)] <- TRUE

  mv <- which(act & has(ms$head_nhdpv2_COMID) & !ms$uri %in% gl)
  start <- match(ms$head_nhdplushr_id[mv], net$id)

  # only heads traced to their outlet along a spine: a moved head then keeps
  # the old path. A full-network trace from a higher head can take another
  # route through a braid.
  out_i <- match(ms$outlet_nhdplushr_id[mv], net$id)
  k <- seq_along(mv)
  spine <- lockstep_reach(start, out_i, net$succ, k) |
    lockstep_reach(out_i, start, net$upsucc, k)
  message("extend_hr_heads: ", sum(!spine), " mainstems traced off the spines keep their head")
  mv <- mv[spine]
  start <- start[spine]
  cur <- start
  claimed <- vector("list", 0L)
  a <- seq_along(mv)
  repeat {
    nx <- net$upsucc[cur[a]]
    # at a divergence the run above belongs to the branch it flows down main to
    ok <- !is.na(nx)
    down <- net$succ[nx[ok]]
    ok[ok] <- !held[nx[ok]] & !is.na(down) & down == cur[a][ok]
    a <- a[ok]
    if (!length(a)) break
    cur[a] <- nx[ok]
    claimed[[length(claimed) + 1L]] <- cur[a]
  }
  claimed <- unlist(claimed, use.names = FALSE)
  stopifnot(!any(duplicated(claimed)))   # no two mainstems climb into one run

  moved <- cur != start
  ms$head_nhdplushr_id[mv[moved]] <- net$id[cur[moved]]
  message("extend_hr_heads: moved ", sum(moved), " NHDPlusHR heads up ",
          length(claimed), " flowlines")
  ms
}

#' Fill Blank NHD Outlets From the 3DHP Network
#'
#' A mainstem with a `head_nhd_permid` and a blank `outlet_nhd_permid` gets
#' the flowline among its CONUS NHD permid lookup rows that flows to none of
#' its own rows on the 3DHP CONUS flow network. Mainstems whose rows have more
#' than one such flowline stay blank.
#'
#' @param ms published-schema mainstems.
#' @param conus_lookup path to `nhd_3dhp_mainstem_lookup.csv` (see
#'   [write_lookups()]).
#' @param conus_network path to `nhd_3dhp_conus_flownetwork.csv`.
#' @return `ms` with blank `outlet_nhd_permid` filled.
fill_nhd_outlets <- function(ms, conus_lookup, conus_network) {
  has <- function(x) !is.na(x) & x != ""
  fill <- which(!ms$superseded & has(ms$head_nhd_permid) & !has(ms$outlet_nhd_permid))
  lk <- data.table::fread(conus_lookup, colClasses = "character", na.strings = "")
  lk <- lk[lk$ref_mainstem_uri %in% ms$uri[fill], ]
  p <- norm_pid(lk$nhd_permid)
  fn <- data.table::fread(conus_network, colClasses = "character",
                          select = c("from_permanent_identifier", "to_permanent_identifier"))
  f <- norm_pid(fn$from_permanent_identifier)
  t <- norm_pid(fn$to_permanent_identifier)
  own <- !is.na(match(f, p)) & lk$ref_mainstem_uri[match(f, p)] == lk$ref_mainstem_uri[match(t, p)]
  sink <- !p %in% f[own %in% TRUE]
  one <- names(which(table(lk$ref_mainstem_uri[sink]) == 1L))
  i <- fill[ms$uri[fill] %in% one]
  ms$outlet_nhd_permid[i] <- lk$nhd_permid[sink][match(ms$uri[i], lk$ref_mainstem_uri[sink])]
  message("fill_nhd_outlets: filled ", length(i), " of ", length(fill), " blank outlet_nhd_permid")
  ms
}
