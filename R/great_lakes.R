# ms <- make_mainstems(targets::tar_read(raw_mainstems))
# new_net <- targets::tar_read(ref_net_v1)
# hr_net <- targets::tar_read(hr_net)

#' Put the Great Lakes Connecting Channels on Their Own Mainstems
#'
#' v3.3 carried the Saint Clair, Detroit, lower Niagara and lower Saint
#' Lawrence on the mainstem of a tributary (issue #34). The nine mainstems in
#' `membership` replace those paths: five connecting channels, lake to lake,
#' and four tributaries ending at their confluence with a channel. The four
#' tributary identifiers that ran on down a channel are superseded, each by
#' the mainstems in `id_table` that name it in `supersedes`. Identifiers in
#' `id_table` that already exist (the Niagara and Saint Lawrence, which stopped
#' short) keep their row and NHDPlusV2 head and are extended. The rest are
#' appended. Mainstems that named a changed identifier as downstream are
#' re-pointed to the mainstem their outlet flowline now joins.
#'
#' @param ms published-schema mainstems from [make_mainstems()].
#' @param new_net path to the reference network geopackage.
#' @param hr_net path to the NHDPlusHR network CSV (`id`, `permid`).
#' @param membership CSV of `name`, `seq`, `id`: reference network flowlines of
#'   each mainstem, head to outlet.
#' @param membership_v2 CSV of `name`, `seq`, `comid`: NHDPlusV2 flowlines of
#'   each mainstem, head to outlet.
#' @param id_table CSV of `mainstem`, `name`, `supersedes` (the v3.3
#'   identifier whose path the mainstem takes over). Never regenerated.
#'
#' @return `ms` with the nine rows replaced or appended and downstream and
#'   encompassing references updated.
update_great_lakes <- function(ms, new_net, hr_net,
                               membership = "data/review/great_lakes_v3_4.csv",
                               membership_v2 = "data/review/great_lakes_v3_4_nhdpv2.csv",
                               id_table = "data/review/great_lakes_v3_4_ids.csv") {

  uri_of <- function(id) paste0("https://geoconnex.us/ref/mainstems/", id)

  mem <- readr::read_csv(membership, col_types = "cic")
  ids <- readr::read_csv(id_table, col_types = "ici")
  stopifnot(!any(duplicated(ids$mainstem)), setequal(ids$name, mem$name),
            !any(duplicated(mem$id)))
  ids$uri <- uri_of(ids$mainstem)
  mem$uri <- ids$uri[match(mem$name, ids$name)]

  v2 <- readr::read_csv(membership_v2, col_types = "cii") |>
    dplyr::arrange(name, seq) |>
    dplyr::group_by(name) |>
    dplyr::summarise(head = dplyr::first(comid), outlet = dplyr::last(comid))
  stopifnot(setequal(v2$name, ids$name))
  v2$uri <- ids$uri[match(v2$name, ids$name)]
  comid_uri <- function(x) paste0("https://geoconnex.us/nhdplusv2/comid/", x)

  net <- sf::read_sf(new_net, query = "SELECT id, toid, gnis_name, length_km, total_da_sqkm, geom
                     FROM reference_network WHERE vector_proc_unit LIKE '04%'")
  stopifnot(all(mem$id %in% net$id))

  hr_ids <- data.table::fread(hr_net, select = c("id", "permid"),
                              colClasses = list(character = c("id", "permid")))
  hr_ids <- as.data.frame(hr_ids)[!duplicated(hr_ids$id), ]

  # mainstem a flowline's water reaches: its own, or the first one downstream.
  # "" where it reaches a lake first.
  joins <- function(flowline) {
    seen <- 0
    while (!is.na(flowline) && flowline %in% net$id && seen < 1000) {
      if (flowline %in% mem$id) return(mem$uri[match(flowline, mem$id)])
      flowline <- net$toid[match(flowline, net$id)]
      seen <- seen + 1
    }
    ""
  }

  mem <- dplyr::arrange(mem, uri, seq)
  new <- lapply(split(mem, mem$uri), function(m) {
    x <- net[match(m$id, net$id), ]
    k <- nrow(x)
    stopifnot(identical(x$toid[-k], x$id[-1]))
    nm <- ifelse(x$gnis_name %in% "", NA, x$gnis_name)
    km <- tapply(x$length_km, nm, sum)
    # an outlet reach can carry the area of the river or lake it joins; take
    # the area above a >10x jump in the last two flowlines
    da <- x$total_da_sqkm
    jump <- which(da[-1] > 10 * da[-k]) + 1
    jump <- jump[jump >= k - 1]
    hr <- sub("^nhdphr-", "", x$id[c(1, k)])
    stopifnot(all(grepl("^nhdphr-", x$id[c(1, k)])), all(hr %in% hr_ids$id))
    dplyr::tibble(
      uri = m$uri[1],
      downstream_mainstem_id = joins(x$toid[k]),
      name_at_outlet = dplyr::last(nm[!is.na(nm)]),
      primary_name = names(km)[which.max(km)],
      lengthkm = sum(x$length_km),
      outlet_drainagearea_sqkm = round(if (length(jump) == 0) da[k] else da[min(jump) - 1], 1),
      head_nhdpv2_COMID = comid_uri(v2$head[match(m$uri[1], v2$uri)]),
      outlet_nhdpv2_COMID = comid_uri(v2$outlet[match(m$uri[1], v2$uri)]),
      head_nhdplushr_id = hr[1], outlet_nhdplushr_id = hr[2],
      head_nhd_permid = hr_ids$permid[match(hr[1], hr_ids$id)],
      outlet_nhd_permid = hr_ids$permid[match(hr[2], hr_ids$id)],
      geom = collapse_lines(list(x)))
  }) |> dplyr::bind_rows() |> sf::st_sf() |> sf::st_transform(sf::st_crs(ms))
  stopifnot(all(sf::st_geometry_type(new) == "LINESTRING"))

  geom_col <- attr(ms, "sf_column")
  i <- match(new$uri, ms$uri)
  dead <- match(unique(uri_of(ids$supersedes)), ms$uri)
  stopifnot(!anyNA(dead), !any(ms$superseded[c(i[!is.na(i)], dead)]),
            !any(ms$uri[dead] %in% new$uri))
  changed <- c(ms$uri[i[!is.na(i)]], ms$uri[dead])

  # a new identifier that starts at the head of the one it supersedes takes
  # that row's head attributes
  heir <- match(new$head_nhdpv2_COMID, ms$head_nhdpv2_COMID[dead])
  heir[!is.na(i)] <- NA
  base <- ifelse(is.na(i), dead[heir], i)

  # the same head flowline can carry another NHDPlusHR id where HU4s overlap;
  # an unchanged head keeps the id already published. The published NHDPlusHR
  # id is kept only where it is the membership head flowline (same permid),
  # not merely where the NHD heads agree.
  b <- which(!is.na(base))
  same_head <- norm_pid(ms$head_nhd_permid[base[b]]) == norm_pid(new$head_nhd_permid[b])
  pub_hr_pid <- norm_pid(hr_ids$permid[match(ms$head_nhdplushr_id[base[b]], hr_ids$id)])
  same_hr <- !is.na(pub_hr_pid) & pub_hr_pid == norm_pid(new$head_nhd_permid[b])
  new$head_nhdplushr_id[b][same_hr] <- ms$head_nhdplushr_id[base[b]][same_hr]
  new$head_nhd_permid[b][same_head] <- ms$head_nhd_permid[base[b]][same_head]
  cols <- setdiff(names(new), c("uri", "geom"))

  # existing identifiers: the registry row is the NHDPlusV2 head
  keep <- new[!is.na(i), ]
  j <- i[!is.na(i)]
  stopifnot(all(ms$head_nhdpv2_COMID[j] == keep$head_nhdpv2_COMID))
  # keep a GNIS id only where its name is unchanged
  ms$name_at_outlet_gnis_id[j][ms$name_at_outlet[j] != keep$name_at_outlet] <- ""
  ms$primary_name_gnis_id[j][ms$primary_name[j] != keep$primary_name] <- ""
  for (col in cols) ms[[col]][j] <- keep[[col]]
  sf::st_geometry(ms)[j] <- sf::st_geometry(keep)

  # new identifiers
  n <- new[is.na(i), ]
  from <- base[is.na(i)]
  add <- ms[rep(j[1], nrow(n)), ]
  blank <- names(add)[vapply(sf::st_drop_geometry(add), is.character, TRUE)]
  for (col in blank) add[[col]] <- ""
  for (col in setdiff(names(add), c(blank, geom_col))) add[[col]] <- NA
  add$featuretype <- ms$featuretype[j[1]]
  add$superseded <- FALSE
  h <- which(!is.na(from))
  for (col in c("head_nhdpv2HUC12", "head_rf1ID", "head_nhdpv1_COMID", "head_2020HUC12"))
    add[[col]][h] <- ms[[col]][from[h]]
  add$name_at_outlet_gnis_id[h] <- ifelse(
    ms$name_at_outlet[from[h]] == n$name_at_outlet[h], ms$name_at_outlet_gnis_id[from[h]], "")
  add$primary_name_gnis_id[h] <- ifelse(
    ms$primary_name[from[h]] == n$primary_name[h], ms$primary_name_gnis_id[from[h]], "")
  add$uri <- n$uri
  add$id <- sub(".*/", "", n$uri)
  for (col in cols) add[[col]] <- n[[col]]
  sf::st_geometry(add) <- sf::st_geometry(n)
  stopifnot(!any(add$id %in% ms$id))

  # superseded identifiers keep their row as published and name their
  # replacements
  ms$superseded[dead] <- TRUE
  ms$downstream_mainstem_id[dead] <- ""
  ms$encompassing_mainstem_basins[dead] <- ""
  ms$new_mainstemid[dead] <- vapply(ms$uri[dead], function(u) {
    paste0("['", paste(ids$uri[uri_of(ids$supersedes) == u], collapse = "', '"), "']")
  }, "")

  ms <- rbind(ms, add)

  # mainstems that flowed to a changed identifier: follow their outlet flowline
  up <- which(!ms$superseded & ms$downstream_mainstem_id %in% changed &
                !ms$uri %in% new$uri)
  stopifnot(all(ms$outlet_nhdplushr_id[up] != ""))
  ms$downstream_mainstem_id[up] <- vapply(
    paste0("nhdphr-", ms$outlet_nhdplushr_id[up]),
    function(f) { stopifnot(f %in% net$id); joins(net$toid[match(f, net$id)]) }, "")

  # encompassing basins: the downstream chain, nearest first
  dn <- setNames(ms$downstream_mainstem_id, ms$uri)
  chain <- function(u) {
    out <- character(0)
    d <- dn[[u]]
    while (d != "") {
      stopifnot(!d %in% out)
      out <- c(out, d)
      d <- dn[[d]]
    }
    if (length(out) == 0) "" else paste0("['", paste(out, collapse = "', '"), "']")
  }
  touched <- which(!ms$superseded & (ms$uri %in% new$uri |
    grepl(paste0(changed, "'", collapse = "|"), ms$encompassing_mainstem_basins)))
  ms$encompassing_mainstem_basins[touched] <- vapply(ms$uri[touched], chain, "")

  # a row superseded in an earlier release has no downstream chain to rebuild;
  # drop a list that names an identifier superseded here
  stale <- ms$superseded &
    grepl(paste0(ms$uri[dead], "'", collapse = "|"), ms$encompassing_mainstem_basins)
  ms$encompassing_mainstem_basins[stale] <- ""

  ms
}

#' Great Lakes rows of the NHDPlusV2 lookup
#'
#' The nine mainstems share NHDPlusV2 level paths, so the level path join in
#' [get_v2_lookup()] cannot separate them; their rows come from the membership.
#'
#' @return data.frame with `uri` and `comid`.
great_lakes_v2_lookup <- function(membership_v2 = "data/review/great_lakes_v3_4_nhdpv2.csv",
                                  id_table = "data/review/great_lakes_v3_4_ids.csv") {
  ids <- readr::read_csv(id_table, col_types = "ici")
  v2 <- readr::read_csv(membership_v2, col_types = "cii")
  stopifnot(setequal(v2$name, ids$name), !any(duplicated(v2$comid)))
  data.frame(uri = paste0("https://geoconnex.us/ref/mainstems/",
                          ids$mainstem[match(v2$name, ids$name)]),
             comid = v2$comid)
}

#' Great Lakes rows of the NHD permanent identifier lookup
#'
#' The 3DHP lookup predates the nine mainstems: it carries the Saint Clair,
#' Detroit and Niagara on 2043035 and runs identifiers across the lakes. Rows
#' on one of the nine or a superseded identifier move to the mainstem whose membership holds
#' the flowline and are dropped where none does. Rows on other identifiers
#' are left alone, and member flowlines the 3DHP lookup does not hold get no
#' row because they have no 3DHP id.
#'
#' @param permid_out data.frame with `uri`, `nhd_permid`, `id3dhp`.
#' @return `permid_out` with the Great Lakes rows re-pointed or dropped.
great_lakes_permid_lookup <- function(permid_out, hr_net,
                                      membership = "data/review/great_lakes_v3_4.csv",
                                      id_table = "data/review/great_lakes_v3_4_ids.csv") {
  ids <- readr::read_csv(id_table, col_types = "ici")
  mem <- readr::read_csv(membership, col_types = "cic")
  mem$uri <- paste0("https://geoconnex.us/ref/mainstems/", ids$mainstem[match(mem$name, ids$name)])
  hr_ids <- data.table::fread(hr_net, select = c("id", "permid"),
                              colClasses = list(character = c("id", "permid")))
  mem$permid <- norm_pid(hr_ids$permid[match(sub("^nhdphr-", "", mem$id), hr_ids$id)])
  stopifnot(!anyNA(mem$permid))

  gl <- permid_out$uri %in% c(mem$uri, paste0("https://geoconnex.us/ref/mainstems/", ids$supersedes))
  permid_out$uri[gl] <- mem$uri[match(norm_pid(permid_out$nhd_permid[gl]), mem$permid)]
  permid_out[!is.na(permid_out$uri), ]
}
