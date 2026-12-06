# to run interactively, use:
# library(targets)
# library(dplyr)
# library(sf)
# enhd_v3 <- tar_read("enhd_v3")
# ref_rivers <- tar_read("ref_rivers_v30")
# new_net <- tar_read("ref_net_v1")
# hr_net <- tar_read("hr_net")
# changes <- tar_read("reconciled_mainstems")
# out_f <- "out/mainstems.gpkg"
# source("R/get_data.R")

#' Initialize and Assemble the Full Mainstems Dataset
#'
#' Orchestrates the end-to-end construction of the reference mainstems dataset
#' by loading inputs, running validation, reconciling all change categories
#' (keep / deprecate / add / HR-replace), assigning geometries and URIs, and
#' linking downstream topology.
#'
#' @param enhd_v3 Path to the ENHD v3 parquet file supplying downstream levelpath info.
#' @param ref_rivers Path to the existing reference rivers geopackage (layer \code{"mainstems"}).
#' @param new_net Path to the updated reference network sf geopackage.
#' @param hr_net Path to the NHDPlusHR network CSV supplying permanent-id lookups.
#' @param changes Named list of change-set data frames (keep, deprecate, add, nhdphr_source_replace, etc.).
#'
#' @return An \code{sf} data frame of all reference mainstems, ready for writing.
initialize_mainstems <- function(enhd_v3, ref_rivers, new_net, hr_net, changes) {
  ref_rivers <- sf::read_sf(ref_rivers, "mainstems")
  new_net <- read_ref_net(new_net)
  enhd_v3 <- arrow::read_parquet(enhd_v3)
  hr_net <- readr::read_csv(hr_net)

  lpv3_lookup_file <- "out/lpv3_lookup.csv"
  
  # this is a lookup table from lp_mainstem_v3 used in the new_net and current reference mainstem
  # It's not used here and is only for validation. lp_v3 is on the way out
  lookups <- readr::read_csv(lpv3_lookup_file, col_types = "cc")

  # https://github.com/internetofwater/ref_rivers/issues/15
  drop_ms <- c(
    "https://geoconnex.us/ref/mainstems/2183898", # this mainstem goes missing?
    "https://geoconnex.us/ref/mainstems/2095401", 
    "https://geoconnex.us/ref/mainstems/988957", 
    "https://geoconnex.us/ref/mainstems/1418010", 
    "https://geoconnex.us/ref/mainstems/101089", 
    "https://geoconnex.us/ref/mainstems/2526870", 
    "https://geoconnex.us/ref/mainstems/2009135", 
    "https://geoconnex.us/ref/mainstems/260773",
      # https://github.com/internetofwater/ref_rivers/issues/12
    "https://geoconnex.us/ref/mainstems/1171783",
    "https://geoconnex.us/ref/mainstems/35294",
    "https://geoconnex.us/ref/mainstems/693625",
    "https://geoconnex.us/ref/mainstems/794163",
    "https://geoconnex.us/ref/mainstems/2623369",
    "https://geoconnex.us/ref/mainstems/1951375",
    "https://geoconnex.us/ref/mainstems/2345807"
  )

  stopifnot(all(new_net$id == trimws(new_net$id)))
  stopifnot(all(new_net$toid == trimws(new_net$toid)))

  # TODO: remove this once reference mainstems is refreshed
  if(any(ref_rivers$head_nhdplushr_id %in% hr_net$permid)) {
    hr_ids <- distinct(select(hr_net, nhdplushrid = id, permid))

    ref_rivers$head_nhdplushr_id[ref_rivers$head_nhdplushr_id %in% hr_ids$permid] <- 
      hr_ids$nhdplushrid[match(ref_rivers$head_nhdplushr_id[ref_rivers$head_nhdplushr_id %in% hr_ids$permid], hr_ids$permid)]
  }

  # this was dropped from the reference network 
  ref_rivers$superseded[ref_rivers$uri == "https://geoconnex.us/ref/mainstems/2183898"] <- TRUE

  # check that the list is all stuff that we are planning to remove
  # stopifnot(any(!lookups$uri[!lookups$lp_mainstem_v3 %in% new_net$lp_mainstem_v3] %in% drop_ms))
  
  stopifnot(all(drop_ms %in% ref_rivers$uri))

  # run validations and fix up new_net ids
  new_net <- validate_ms_inputs(ref_rivers, new_net, hr_net, lookups, drop_ms)
  
  # Filter to rows with valid lp_mainstem_v3 and join downstream levelpath info, removing disconnected mainstems.
  new_net_nolp <- get_new_net_nolp(new_net)

  # Extract distinct downstream mainstem relationships, resolving duplicates and validating connectivity.
  new_dm <- get_new_dm(new_net_nolp, enhd_v3)

  changes$add <- fix_hr_outlets(changes$add, new_net, readr::read_csv("data/review/drop_diverted_outlet.csv", col_types = "ccc"))

  # Reconcile superseded, kept, deprecated, added, and replaced mainstems into a unified output dataset.
  ms_out <- get_ms_out(ref_rivers, changes)

  # Verify each outlet id is a member of its assigned levelpath, fixing discrepancies where needed.
  ms_out <- clean_outlet(ms_out, new_net)

  # Combine mainstem data with NHDPlusHR source info and construct HR mainstem geometries in parallel.
  ms_out <- add_hr_mainstems(ms_out, new_net, get_nhdphr_source_extra(new_net_nolp), changes)
  rm(new_net, new_net_nolp, changes); gc()

  # Match mainstems with existing reference river ids based on headwater locations to assign uris.
  ms_out <- add_ref_uri(ms_out, ref_rivers, drop_ms)

  # Join downstream mainstem relationships and remove orphaned mainstems lacking valid connections.
  ms_out <- add_dn_ms(ms_out, new_dm, ref_rivers, drop_ms)
  rm(new_dm); gc()

  # Identify available mainstem ids in the sequence and assign them to new mainstems.
  ms_out <- assign_new_ms_ids(ms_out)

  # Add downstream mainstem IDs by looking up output URIs keyed by levelpath.
  ms_out <- add_dm_ms_id(ms_out)

  # https://github.com/internetofwater/ref_rivers/issues/15
  ms_out$superseded[ms_out$uri %in% drop_ms] <- TRUE

  # quadruple check
  stopifnot(!any(is.na(ms_out$uri)))
  stopifnot(!any(is.na(ms_out$id)))
  stopifnot(all(ref_rivers$uri %in% ms_out$uri))
  rm(ref_rivers, drop_ms); gc()

  # somehow these get flipped to NA Maybe track down where?
  ms_out$head_nhdpv2_COMID[ms_out$uri == "https://geoconnex.us/ref/mainstems/2183898"] <- ""
  ms_out$outlet_nhdpv2_COMID[ms_out$uri == "https://geoconnex.us/ref/mainstems/2183898"] <- ""

  new <- readr::read_csv("data/review/new_ms_updates.csv")

  update <- dplyr::group_by(new, uri) |>
    dplyr::summarise(
      new_mainstemid = paste0(
        "['", paste(new_mainstem, collapse = "', '"), "']"
      )
    )

  ms_out <- as.data.frame(ms_out) |>
    dplyr::rows_update(update, by = "uri") |>
    sf::st_sf()

  unwrap <- function(vec) {
    lapply(vec, function(x) {
      if (is.na(x) | x == "") return("")
      x <- gsub("'|\\[|\\]", "", x)
      trimws(unlist(strsplit(x, ","), use.names = FALSE))
    })
  }

  all_new <- unwrap(ms_out$new_mainstemid)

  remove <- c(
  `https://geoconnex.us/ref/mainstems/1921673` = "https://geoconnex.us/ref/mainstems/2244483",
  `https://geoconnex.us/ref/mainstems/2323762` = "https://geoconnex.us/ref/mainstems/2078529",
  `https://geoconnex.us/ref/mainstems/189071` = "https://geoconnex.us/ref/mainstems/239979",
  `https://geoconnex.us/ref/mainstems/2290511` = "https://geoconnex.us/ref/mainstems/2573716",
  `https://geoconnex.us/ref/mainstems/2028663` = "https://geoconnex.us/ref/mainstems/2577508",
  `https://geoconnex.us/ref/mainstems/2028588` = "https://geoconnex.us/ref/mainstems/2577508",
  `https://geoconnex.us/ref/mainstems/2025657` = "https://geoconnex.us/ref/mainstems/2588994",
  `https://geoconnex.us/ref/mainstems/2614006` = "https://geoconnex.us/ref/mainstems/2592308"
  )

  for(r in seq_len(length(remove))) {
    row <- which(ms_out$uri == remove[r])
    message(ms_out$new_mainstemid[row])
    message(all_new[[row]])
    all_new[[row]] <- all_new[[row]][all_new[[row]] != names(remove)[r]]
    if(length(all_new[[row]]) == 0 || all_new[[row]] == "") {
      update <- ""
    } else {
      update <- paste0(
        "['", paste(all_new[[row]], collapse = "', '"), "']"
      )
    }
    message(

    update  

    )
    ms_out$new_mainstemid[row] <- update
  }

  ms_out$downstream_mainstem_id[ms_out$superseded] <- ""

  ms_out
}

# we have a bunch of lp mainstems (nhdplusv2) that span multiple levelpaths (nhdplushr)
# the outlet of the top levelpath needs to be the outlet of the lp mainstem
fix_hr_outlets <- function(adds, new_net, to_fix) {

  # the complete paths we need to look at
  paths <- filter(new_net, lp_mainstem_v3 %in% to_fix$lp_mainstem_v3)

  # make sure we have everything we need
  stopifnot(all(to_fix$lp_mainstem_v3 %in% paths$lp_mainstem_v3))
  # levelpath_unique in to_fix is not checked: levelpath values change between
  # reference network releases

  # expect more levelpaths
  stopifnot(length(unique(paths$levelpath)) > length(unique(paths$lp_mainstem_v3)))

  paths2 <- sf::st_drop_geometry(paths) |>
    # type conversion for join
    mutate(lp_mainstem_v3 = as.numeric(lp_mainstem_v3)) |>
    # join incoming mainstems to get head and outlet id
    left_join(select(sf::st_drop_geometry(adds), lp_mainstem_v3, head_nhdplushr_id, outlet_nhdplushr_id), by = "lp_mainstem_v3") |>
    # group by the path we want a new outlet for
    group_by(levelpath) |>
    # we only care about the levelpath with the lpv3 head
    mutate(has_head = any(gsub("nhdphr-", "", id) == head_nhdplushr_id)) |>
    # filter so we only have what we need
    filter(has_head)
  
  # expect one levelpath per lpv3
  stopifnot(length(unique(paths2$levelpath)) == length(unique(paths2$lp_mainstem_v3)))

  paths2 <- paths2 |>
    mutate(head_nhdplushr_id_check = gsub("nhdphr-", "", id[1]), outlet_nhdplushr_id = gsub("nhdphr-", "", id[n()]))

  # sanity check that the heads were the same
  stopifnot(all(paths2$head_nhdplushr_id_check == paths2$head_nhdplushr_id))

  paths2 <- select(ungroup(paths2), lp_mainstem_v3, outlet_nhdplushr_id) |>
    distinct()

  dplyr::rows_update(as.data.frame(adds), paths2, by = "lp_mainstem_v3") |> sf::st_sf()
}

#' Write the lp_mainstem_v3 Lookup Table
#'
#' Exports a two-column CSV mapping each active mainstem URI to its
#' \code{lp_mainstem_v3} identifier; used downstream for validation and
#' cross-version reconciliation.
#'
#' @param ms_out \code{sf} data frame returned by [initialize_mainstems()].
#' @param lpv3_lookup_file Output CSV path (default \code{"out/lpv3_lookup.csv"}).
#'
#' @return Invisibly returns \code{lpv3_lookup_file}.
write_lp_v3_lookup <- function(ms_out, lpv3_lookup_file = "out/lpv3_lookup.csv",
                               great_lakes_ids = "data/review/great_lakes_v3_4_ids.csv") {
  # superseded after initialize_mainstems(), in update_great_lakes()
  gl <- readr::read_csv(great_lakes_ids, col_types = "ici")
  gl <- paste0("https://geoconnex.us/ref/mainstems/", gl$supersedes)

  # write lpv3_lookup 
  st_drop_geometry(ms_out) |>
    filter(!superseded, !uri %in% gl) |>
    select(uri, lp_mainstem_v3) |>
    distinct() |>
    readr::write_csv(lpv3_lookup_file)

  lpv3_lookup_file
}

#' Finalize the Mainstems Output
#'
#' Thin wrapper that calls [make_clean_mainstems()] to apply final schema
#' selection, name formatting, CRS enforcement, and length correction before
#' the dataset is written to disk.
#'
#' @param ms_out \code{sf} data frame returned by [initialize_mainstems()].
#'
#' @return A cleaned \code{sf} data frame ready for output.
make_mainstems <- function(ms_out) {

  ms_out <- make_clean_mainstems(ms_out)

}

#' Add Full Downstream Levelpath Chains
#'
#' Recursively resolves the complete chain of downstream levelpaths for every
#' mainstem in \code{network} and appends the result as a JSON-array string
#' column \code{down_levelpaths}; called inside [add_dn_ms()].
#'
#' @param network \code{sf} data frame containing \code{levelpathi} and
#'   \code{dnlevelpat} columns.
#'
#' @return \code{network} with an added \code{down_levelpaths} character column.
add_dm <- function(network) {

  lp_to_uri <- select(st_drop_geometry(network), levelpathi, uri) |>
    filter(!is.na(levelpathi)) |>
    distinct()

  stopifnot(!any(duplicated(lp_to_uri$levelpathi)))
  stopifnot(!any(duplicated(lp_to_uri$uri)))

  lp <- select(st_drop_geometry(network), levelpathi, dnlevelpat) |>
    filter(!is.na(levelpathi) & levelpathi != dnlevelpat)
  
  dnlp <- data.frame(lp = seq(0, (max(lp$levelpathi)))) |>
    left_join(lp, by = c("lp" = "levelpathi"))
  
  dnlp <- dnlp$dnlevelpat[2:nrow(dnlp)]
  
  get_dlp <- function(x, dnlp) {
    out <- dnlp[x]
    
    if(is.na(out) || out == 0) {
      return()
    }
    
    c(out, get_dlp(out, dnlp))
    
  }
  
  all_lp <- unique(lp$levelpathi)
  
  all_lp <- pbapply::pblapply(all_lp, get_dlp, dnlp = dnlp)

  # expand chains to long-form, join URIs, then collapse back
  all_lp_long <- data.frame(
    levelpathi = rep(unique(lp$levelpathi), lengths(all_lp)),
    dn_lp = unlist(all_lp)
  )

  all_lp_long <- dplyr::inner_join(all_lp_long, lp_to_uri,
                                    by = c("dn_lp" = "levelpathi"))

  all_lp <- dplyr::group_by(all_lp_long, levelpathi) |>
    dplyr::summarize(dnlp = paste0("['", paste(uri, collapse = "', '"), "']"),
                     .groups = "drop") |>
    as.data.frame()

  # add back any levelpaths with no downstream URIs
  missing_lp <- unique(lp$levelpathi)[!unique(lp$levelpathi) %in% all_lp$levelpathi]
  if (length(missing_lp) > 0) {
    all_lp <- rbind(all_lp, data.frame(levelpathi = missing_lp, dnlp = NA_character_))
  }
  
  network |>
    left_join(all_lp, by = "levelpathi") |>
    rename(down_levelpaths = dnlp)
}

#' Split a Vector into N Balanced Chunks
#'
#' Divides vector \code{x} into \code{n} roughly equal-sized groups; used to
#' partition mainstem lists for balanced parallel processing in
#' [add_hr_mainstems()] and [make_nonref()].
#'
#' @param x A vector to split.
#' @param n Number of chunks to produce.
#'
#' @return A list of length \code{n} containing subsets of \code{x}.
split_number_chunks <- function(x, n) {
  split(x, cut(seq_along(x), n, labels = FALSE))
}

#' Collapse a List of sf Geometries into Single LineStrings
#'
#' Merges each element of \code{g} (an sf object with multiple flowline
#' segments) into a single 2-D LineString; used in [add_hr_mainstems()] and
#' [make_nonref()] before writing geometries back to the mainstem layer.
#'
#' @param g A list of \code{sf} objects, each containing one or more linestring
#'   features to collapse.
#'
#' @return An \code{sfc} of LineStrings, one per element of \code{g}.
collapse_lines <- function(g) {
  
  get_single_line <- function(gg) {
    sf::st_sfc(
      sf::st_linestring(
        sf::st_coordinates(sf::st_geometry(gg))[, 1:2]), 
      crs = sf::st_crs(gg))
  }
  
  do.call(c, lapply(g, get_single_line))
  
}

# library(targets)
# library(dplyr)
# library(sf)
# mainstems <- sf::read_sf("out/mainstems.gpkg", "mainstems")
# new_net <- tar_read("ref_net_v1")
# lookup <- "out/nhdpv2_lookup.csv"
#' Build Non-Reference Mainstem Geometries
#'
#' Constructs mainstem-level summaries and collapsed LineString geometries for
#' flowlines in the reference network that are not covered by the core reference
#' mainstems (NHDPlusHR features without a v3 levelpath assignment, and NHDPlusV2
#' features absent from the lookup table), writing the result to a geopackage.
#'
#' @param mainstems \code{sf} data frame of existing reference mainstems.
#' @param new_net Path to the reference network geopackage.
#' @param lookup Path to the NHDPlusV2 lookup CSV mapping COMIDs to network ids.
#' @param out_f Output geopackage path (default \code{"out/extra_mainstems.gpkg"}).
#'
#' @return Invisibly returns the written \code{sf} object of extra mainstems.
make_nonref <- function(mainstems, new_net, lookup, out_f = "out/extra_mainstems.gpkg") {
  new_net <- read_ref_net(new_net)
  new_net$topo_sort <- NULL # recomputed below, not taken from the release
  lookup <- readr::read_csv(lookup)
  
  lookup$id <- paste0("nhdpv2-", lookup$comid)

  extra_geom <- dplyr::bind_rows(new_net[new_net$source == "nhdphr" & is.na(new_net$lp_mainstem_v3),], 
                                 new_net[new_net$source == "nhdpv2" & !new_net$id %in% lookup$id,]) |>
    hydroloom::add_topo_sort() |>
    mutate(levelpath = paste0(vector_proc_unit, levelpath)) |>
    arrange(desc(topo_sort)) |>
    select(-vector_proc_unit, -topo_sort)
  
  out <- sf::st_drop_geometry(extra_geom) |>
    select(id, toid, levelpath, length_km, total_da_sqkm, gnis_name)
  
  common_name <- select(out, levelpath, gnis_name) |>
    filter(gnis_name != "" & !is.na(gnis_name)) |>
    add_count(levelpath, gnis_name) |>
    group_by(levelpath) |>
    mutate(common_name = gnis_name[n == max(n)][1]) |>
    select(-all_of(c("n", "gnis_name"))) |>
    ungroup() |>
    distinct()
  
  out <- left_join(out, common_name, by = "levelpath") |>
    group_by(levelpath) |>
    summarize(levelpath = levelpath[1],
              name_at_outlet = gnis_name[n()],
              common_GNIS_NAME = common_name[1],
              head_id = id[1],
              outlet_id = id[n()],
              lengthkm = sum(length_km),
              outlet_drainagearea_sqkm = total_da_sqkm[1])
    
  extra_geom <- extra_geom |>
    select(levelpath) |>
    group_by(levelpath) |>
    group_split(.keep = TRUE) |>
    split_number_chunks(80)
  
  cl <- parallel::makeCluster(12)
  on.exit(parallel::stopCluster(cl))
  
  ids <- do.call(c, lapply(extra_geom, \(x) unique(do.call(c, lapply(x, \(y) y$levelpath)))))

  extra_geom <- do.call(c, pbapply::pblapply(extra_geom, collapse_lines, cl = cl))
  
  out <- left_join(out, sf::st_sf(levelpath = ids,
                              geom = extra_geom),
                   by = "levelpath")  
  
  sf::write_sf(out, out_f, "extra_mainstems")
}

#' Validate the Final Mainstems Dataset
#'
#' Runs a comprehensive suite of assertions on the completed mainstems
#' \code{sf} object — checking CRS, geometry type, required columns, URI
#' patterns, topology integrity, and numeric ranges — before the dataset
#' is written to disk.
#'
#' @param ms_out \code{sf} data frame returned by [make_mainstems()].
#'
#' @return \code{TRUE} invisibly if all checks pass; stops with an error otherwise.
validate_mainstems <- function(ms_out) {

  check <- function(cond, msg) {
    if (!isTRUE(cond)) stop("validate_mainstems: ", msg, call. = FALSE)
  }

  check_uri <- function(x, rgx, missing = "") {
    if(isFALSE(missing)) {
      check(all(grepl(rgx, x)),
            paste0("URI pattern mismatch for field with regex: ", rgx))
    } else {
      check(all(grepl(rgx, x) | x == missing),
            paste0("URI pattern mismatch for field with regex: ", rgx))
    }
  }

  # ── Schema & Types ─────────────────────────────────────────────────────────

  check(sf::st_crs(ms_out) == sf::st_crs(4326),
        "CRS must be EPSG:4326")

  check(sf::st_geometry_type(ms_out, by_geometry = FALSE) == "LINESTRING",
        "Geometry must be LINESTRING")

  check(is.character(ms_out$id),
        "id must be character")

  check(is.logical(ms_out$superseded),
        "superseded must be logical")

  expected_type <- "['https://www.opengis.net/def/schema/hy_features/hyf/HY_FlowPath', 'https://www.opengis.net/def/schema/hy_features/hyf/HY_WaterBody']"
  check(all(ms_out$featuretype == expected_type),
        "featuretype must match expected HY_Features type string")

  required_cols <- c(
    "id", "uri", "featuretype", "downstream_mainstem_id",
    "encompassing_mainstem_basins", "name_at_outlet",
    "name_at_outlet_gnis_id", "primary_name", "primary_name_gnis_id",
    "lengthkm", "outlet_drainagearea_sqkm", "head_nhdpv2_COMID",
    "outlet_nhdpv2_COMID", "head_nhdplushr_id", "outlet_nhdplushr_id",
    "head_nhd_permid", "outlet_nhd_permid", "head_nhdpv2HUC12",
    "outlet_nhdpv2HUC12", "head_rf1ID", "outlet_rf1ID",
    "head_nhdpv1_COMID", "outlet_nhdpv1_COMID", "head_2020HUC12",
    "outlet_2020HUC12", "superseded", "new_mainstemid", "headwater_type")
  missing_cols <- setdiff(required_cols, names(ms_out))
  check(length(missing_cols) == 0,
        paste0("Missing required columns: ", paste(missing_cols, collapse = ", ")))

  check(all(ms_out$headwater_type %in% c("headwater", "divergence", "waterbody", "")) &&
          all(ms_out$headwater_type[ms_out$superseded] == ""),
        "headwater_type must be headwater, divergence, waterbody or blank, and blank on superseded rows")

  # ── Uniqueness ─────────────────────────────────────────────────────────────

  check(!any(duplicated(ms_out$id)),
        "Duplicate id values found")

  check(!any(duplicated(ms_out$uri)),
        "Duplicate uri values found")

  non_empty_head_v2 <- ms_out$head_nhdpv2_COMID[ms_out$head_nhdpv2_COMID != "" & !ms_out$superseded]
  check(!any(duplicated(non_empty_head_v2)),
        "Duplicate non-empty head_nhdpv2_COMID values found")

  # ── Completeness ───────────────────────────────────────────────────────────

  check(!any(is.na(ms_out$uri)),
        "NA values found in uri")

  check(!any(is.na(ms_out$id)),
        "NA values found in id")

  check(all(!is.na(ms_out$uri[ms_out$superseded]) &
              ms_out$uri[ms_out$superseded] != ""),
        "Superseded rows must have non-empty uri")

  check(all(!is.na(ms_out$id[ms_out$superseded]) &
              ms_out$id[ms_out$superseded] != ""),
        "Superseded rows must have non-empty id")

  active <- ms_out[!ms_out$superseded, ]
  has_v2 <- active$head_nhdpv2_COMID != "" & active$outlet_nhdpv2_COMID != ""
  has_hr <- active$head_nhdplushr_id != "" & active$outlet_nhdplushr_id != ""
  has_permid <- active$head_nhd_permid != "" & active$outlet_nhd_permid != ""
  check(all(has_v2 | has_hr | has_permid),
        "Non-superseded rows must have at least one head/outlet ID pair (v2, HR or NHD permid)")

  # ── URI Pattern Checks ─────────────────────────────────────────────────────

  check_uri(ms_out$uri, "^https://geoconnex\\.us/ref/mainstems/\\d+$", FALSE)
  check_uri(ms_out$name_at_outlet_gnis_id, "^https://geoconnex\\.us/usgs/gnis/\\d+$", "")
  check_uri(ms_out$primary_name_gnis_id, "^https://geoconnex\\.us/usgs/gnis/\\d+$", "")
  check_uri(ms_out$head_nhdpv2_COMID, "^https://geoconnex\\.us/nhdplusv2/comid/\\d+$", "")
  check_uri(ms_out$outlet_nhdpv2_COMID, "^https://geoconnex\\.us/nhdplusv2/comid/\\d+$", "")
  check_uri(ms_out$head_nhdpv2HUC12, "^https://geoconnex\\.us/nhdplusv2/huc12/\\d+$", "")
  check_uri(ms_out$outlet_nhdpv2HUC12, "^https://geoconnex\\.us/nhdplusv2/huc12/\\d+$", "")
  # check_uri(ms_out$head_nhdplushr_id, "^nhdphr-\\d+$", "")
  # check_uri(ms_out$outlet_nhdplushr_id, "^nhdphr-\\d+$", "")

  # "nhdpv2" can not appear in the nhdplushr head and outlet ids
  check(!any(grepl("nhdpv2", ms_out$head_nhdplushr_id) |
               grepl("nhdpv2", ms_out$outlet_nhdplushr_id)),
        "nhdpv2 string found in nhdplushr ID fields")

  # ── Topology & Referential Integrity ────────────────────────────────────────

  # TODO: review logic on these three checks -- !all(x %in% non_superseded)
  # may be inverted from intent (see plan notes)
  # all new mainstemid must be not superseded
  
  unwrap <- function(vec) {
    vec <- vec[vec != ""]
    vec <- gsub("'|\\[|\\]", "", vec)
    trimws(unlist(strsplit(vec, ","), use.names = FALSE))
  }
  
  all_new <- unwrap(unlist(ms_out$new_mainstemid))

  missing <- all_new[!all_new %in% ms_out$uri[!ms_out$superseded]]

  # non-empty new_mainstemid must reference an existing uri
  check(length(missing) == 0,
        "new_mainstemid contains URIs not found in ms_out$uri")

  # all mainstem topology goes to stuff that exists
  missing <- ms_out$downstream_mainstem_id[ms_out$downstream_mainstem_id != "" &!ms_out$downstream_mainstem_id %in% ms_out$uri[!ms_out$superseded]]

  # non-empty downstream_mainstem_id must reference an existing uri
  
  check(length(missing) == 0,
       "downstream_mainstem_id contains URIs not found in ms_out$uri")

  all_encompassing <- unwrap(unlist(ms_out$encompassing_mainstem_basins))

  missing <- unique(all_encompassing[!all_encompassing %in% ms_out$uri[!ms_out$superseded]])

  stopifnot(length(missing) == 0)

  check(length(missing) == 0,
        "encompassing_mainstem_basins contains URIs not found in ms_out$uri")

  # ── Cross-field Consistency ─────────────────────────────────────────────────

  check(all(ms_out$downstream_mainstem_id[ms_out$superseded] == ""),
      "Superseded rows must have empty downstream_mainstem_id")

  # ── Numeric Range Checks ────────────────────────────────────────────────────

  check(all(ms_out$lengthkm > 0 & ms_out$lengthkm < 5000),
        "lengthkm must be > 0 and < 5000")

  check(all(is.na(ms_out$outlet_drainagearea_sqkm) |
              (ms_out$outlet_drainagearea_sqkm >= 0 &
                 ms_out$outlet_drainagearea_sqkm < 3e6)),
        "outlet_drainagearea_sqkm must be NA or in [0, 3e6)")

  invisible(TRUE)
}

# Also defined in https://code.usgs.gov/wma/nhgf/reference-fabric/reference-network
  idf <- function(ids, prefix = "") {
    if(is.numeric(ids)) ids <- floor(ids)
    ifelse(is.na(ids), NA_character_, 
      trimws(paste0(prefix, format(ids, trim = TRUE, scientific = FALSE))))
  }

#' Validate and Patch Reference Network Inputs
#'
#' Checks join-key uniqueness, ID formatting, and network outlet integrity on
#' the input datasets, then patches in extra levelpath assignments for
#' connectivity-gap mainstems listed in \code{add_extra_lookup}; called at the
#' start of [initialize_mainstems()] via [validate_ms_inputs()].
#'
#' @param ref_rivers \code{sf} data frame of existing reference mainstems.
#' @param new_net \code{sf} data frame of the updated reference network flowlines.
#' @param hr_net Data frame of NHDPlusHR network rows with \code{id} and \code{permid} columns.
#' @param lookups Data frame mapping \code{uri} to \code{lp_mainstem_v3} from the prior lookup CSV.
#' @param drop_ms Character vector of mainstem URIs to be superseded this run.
#' @param add_extra_lookup Path to CSV of deprecated mainstems requiring extra levelpath patches.
#'
#' @return \code{new_net} with extra levelpath assignments applied where needed.
validate_ms_inputs <- function(ref_rivers, new_net, hr_net, lookups, drop_ms, add_extra_lookup = "data/review/deprecated_lookup.csv") {

  hr_ids <- distinct(select(hr_net, nhdplushrid = id, permid))
  
  # make sure out join keys are unique
  stopifnot(!any(duplicated(hr_ids$permid)))
  stopifnot(!any(duplicated(new_net$id)))

  # must not have scientific notation in ids
  stopifnot(!any(grepl("e", new_net$lp_mainstem_v3)))
  
  stopifnot(all(new_net$toid == "" | new_net$toid %in% new_net$id)) # verify that all outlets are ""
  
  # expect the lookup to have all current mainstems
  # stopifnot(all(ref_rivers$uri[!ref_rivers$superseded] %in% c(lookups$uri, drop_ms)))
  
  # these are where we needed to add a few extra mainstems to ensure downstream connectivity.
  # they should all be present from lookups.
  add_extra <- readr::read_csv(add_extra_lookup)

  add_extra$id <- idf(add_extra$head_nhdplushr_id, "nhdphr-")

  stopifnot(all(add_extra$id %in% new_net$id))

  # only relevant where there is no lp_mainstem_v3
  add_extra_lps <- filter(add_extra, id %in% new_net$id[is.na(new_net$lp_mainstem_v3)])

  add_extra_lps <- unique(new_net$levelpath[new_net$id %in% add_extra_lps$id])

  add_extra_lps <- data.frame(levelpath = add_extra_lps, lp_mainstem_v3 = format(seq(8e6, 8e6 + length(add_extra_lps) - 1), scientific = FALSE))

  lp_before <- new_net$lp_mainstem_v3

  ## need to grab what is being replaced and discount it from lookups ##
  new_net <- dplyr::rows_update(as.data.frame(new_net), add_extra_lps, by = "levelpath") |> sf::st_sf()

  # TODO remove in a later release (see data/review/make_hold_extra_flowlines_v3_4.R).
  # The heads in this file keep the flowlines listed for them, not the ones on
  # the network levelpath of the head, which moved in reference network 1.1.2.
  # Where the levelpath already has the listed flowlines this changes nothing.
  hold <- readr::read_csv("data/review/hold_extra_flowlines_v3_4.csv", col_types = "cc")
  for(h in unique(hold$head_nhdplushr_id)) {
    lp <- new_net$lp_mainstem_v3[new_net$id == paste0("nhdphr-", h)]
    keep <- new_net$id %in% paste0("nhdphr-", hold$nhdplushr_id[hold$head_nhdplushr_id == h])
    stopifnot(length(lp) == 1, as.numeric(lp) >= 8e6,
              sum(keep) == sum(hold$head_nhdplushr_id == h))
    off <- which(new_net$lp_mainstem_v3 == lp & !keep)
    new_net$lp_mainstem_v3[off] <- lp_before[off]
    new_net$lp_mainstem_v3[keep] <- lp
  }

  topo_sort <- select(sf::st_drop_geometry(new_net), id, fromnode, tonode, divergence) |>
    hydroloom::add_toids(return_dendritic = FALSE) |>
    hydroloom::add_topo_sort() |>
    select(id, topo_sort) |>
    distinct()

  new_net$topo_sort <- NULL # recomputed here, not taken from the release

  left_join(new_net, topo_sort, by = "id")

}

#' Filter Reference Network to Levepath-Assigned Rows
#'
#' Restricts the reference network to rows with a valid \code{lp_mainstem_v3},
#' joins downstream levelpath information, then removes mainstems that are
#' disconnected from the rest of the network; called inside [initialize_mainstems()].
#'
#' @param new_net \code{sf} data frame of the validated reference network from [validate_ms_inputs()].
#'
#' @return A non-spatial data frame of connected, levelpath-assigned network rows.
get_new_net_nolp <- function(new_net) {
  # we are only considering where lp_mainstem_v3 is populated
  # NOTE that some lp_mainstem_v3 values in this are newly introduced and will not join 
  # to the v2 enhd network.
  new_net_nolp <- filter(sf::st_drop_geometry(new_net), !is.na(lp_mainstem_v3))
  
  # add down levelpath to reference network
  new_net_nolp <- left_join(new_net_nolp, distinct(select(st_drop_geometry(new_net_nolp), 
  id, dnlpv3 = lp_mainstem_v3)), 
  by = c("toid" = "id"))
  
  ################# 
  # work out downstream mainstems using new_net as the source for consistency
  # these are where the dnlpv3 is NA but the network connects. 
  # we don't want to keep mainstems like this.
  #################
  
  disconnected <- new_net_nolp$id[new_net_nolp$toid != "" & is.na(new_net_nolp$dnlpv3) & new_net_nolp$lp_mainstem_v3 < 7e6]
  
  # get all the network above these disconnects
  above_disconnect <- unlist(hydroloom::navigate_network_dfs(new_net_nolp, disconnected, direction = "up"))
  
  avoid <- new_net_nolp$id[as.numeric(new_net_nolp$lp_mainstem_v3) > 7e6]
  
  remove <- filter(new_net_nolp, id %in% above_disconnect & !id %in% avoid)
  
  new_net_nolp <- filter(new_net_nolp, !id %in% remove$id)
  
  # validate this fix 5 on 1/19/26
  stopifnot(nrow(new_net_nolp[new_net_nolp$toid != "" & is.na(new_net_nolp$dnlpv3),]) >= 5)

  new_net_nolp
}

#' Derive Distinct Downstream Mainstem Relationships
#'
#' Builds a one-row-per-mainstem lookup of downstream levelpath values,
#' resolving duplicate downstream assignments by cross-referencing the ENHD v3
#' network and a small set of manual overrides; called inside [initialize_mainstems()].
#'
#' @param new_net_nolp Non-spatial data frame from [get_new_net_nolp()].
#' @param enhd_v3 ENHD v3 data frame supplying authoritative downstream levelpath values.
#'
#' @return A two-column data frame (\code{lp_mainstem_v3}, \code{dnlpv3}) with no duplicates.
get_new_dm <- function(new_net_nolp, enhd_v3) {
  
  new_dm <- distinct(select(new_net_nolp, 
                            dnlpv3, lp_mainstem_v3)) |>
    mutate(dnlpv3 = tidyr::replace_na(as.numeric(dnlpv3), 0),
           lp_mainstem_v3 = as.numeric(lp_mainstem_v3)) |>
    filter(lp_mainstem_v3 != dnlpv3)
  
  dup_down <- filter(new_dm, lp_mainstem_v3 %in% lp_mainstem_v3[duplicated(lp_mainstem_v3)])
  
  enhd_v3_dnlp <- select(enhd_v3, lp_mainstem_v3 = levelpathi, dnlpv3_enhd = dnlevelpat) |>
    filter(lp_mainstem_v3 != dnlpv3_enhd)
  
  # must be distinct
  stopifnot(length(unique(enhd_v3_dnlp$lp_mainstem_v3)) == nrow(enhd_v3_dnlp))
  
  dup_down <- left_join(dup_down, enhd_v3_dnlp, by = "lp_mainstem_v3")
  
  dup_down_nomatch <- group_by(dup_down, lp_mainstem_v3) |>
    filter(!any(dnlpv3 == dnlpv3_enhd))
  
  dup_down_match <- filter(dup_down, dnlpv3 == dnlpv3_enhd)
  
  override <- data.frame(lp_mainstem_v3 = c(148773, 313256, 2589752, 1919814, 2090617, 2119874, 2599701, 1881754, 8000017, 8000086, 8000092, 8000013, 8000076, 8000081, 8000012, 8000075, 8000080, 8000006, 8000011, 8000074, 8000079),
                         dnlpv3 = c(312191, 183508, 2589168, 1919808, 2090618, 2119871, 2592712, 7000028, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0))
  
  dup_down_match <- bind_rows(dup_down_match, override) |>
    select(-dnlpv3_enhd)
  
  # must be distinct
  stopifnot(nrow(dup_down_match) == length(unique(dup_down_match$lp_mainstem_v3)))
  # must have all lp_mainstems
  stopifnot(all(dup_down$lp_mainstem_v3 %in% dup_down_match$lp_mainstem_v3))
  
  new_dm <- filter(new_dm, !lp_mainstem_v3 %in% dup_down_match$lp_mainstem_v3) |>
    bind_rows(dup_down_match) |>
    distinct()
  
  # must be unique
  stopifnot(!any(duplicated(new_dm$lp_mainstem_v3)))
  # must have all to navigate to
  stopifnot(all(new_dm$dnlpv3 == 0 | new_dm$dnlpv3 %in% new_dm$lp_mainstem_v3))

  new_dm
}

#' Reconcile All Mainstem Change Categories into a Unified Dataset
#'
#' Combines the five change categories (previously superseded, kept, deprecated,
#' added, and HR-sourced replacements/additions) from \code{ref_rivers} and
#' \code{changes} into a single \code{sf} data frame with a consistent schema;
#' called inside [initialize_mainstems()].
#'
#' @param ref_rivers \code{sf} data frame of existing reference mainstems.
#' @param changes Named list of change-set data frames from the targets pipeline.
#'
#' @return An \code{sf} data frame of all mainstems with harmonized attributes.
get_ms_out <- function(ref_rivers, changes) {
    ##################
  # reconcile and compile sources of mainstems
  ##################
  
  # category 0: previously superseded reference rivers
  pass_on <- filter(ref_rivers, superseded)
  
  # category 1: changes$keep
  # - these are all the mainstems that are staying the same
  # - don't need to do anything for these -- they just get passed through.
  changes$keep$superseded <- FALSE
  
  # category 2: changes$deprecate
  # - these deprecated mainstems have been verified through manual review.
  # - they are all in the NHDPlusHR domain
  changes$deprecate$superseded <- TRUE
  
  changes$deprecate <- rename(changes$deprecate, any_of(c(comment = "note")))
  # category 3: changes$add
  # - these are all the mainstems that are being added and are in the NHDPlusV2 domain
  # - They will need new mainstem ids
  changes$add$superseded <- FALSE
  
  # category 4: changes$nhdphr_source_replace
  # these are all the mainstems that are being replaced in the NHDPlusHR domain
  # See changes$changelog for changelog info
  stopifnot(all(changes$nhdphr_source_replace$lp_mainstem_v3 %in% changes$keep$lp_mainstem_v3))
  changes$nhdphr_source_replace$superseded <- FALSE
  
  changes$changelog$change <- paste0("January 2026 change: ", changes$changelog$change)
  
  changes$nhdphr_source_replace <- left_join(changes$nhdphr_source_replace, 
                                             dplyr::rename(changes$changelog, comment = change), by = "reference_mainstem")
  
  changes$keep <- filter(changes$keep, !lp_mainstem_v3 %in% changes$nhdphr_source_replace$lp_mainstem_v3)
  
  # category 5: changes$nhdphr_source_new
  # these are all the mainstems that are being added in the NHDPlusHR domain
  stopifnot(all(changes$nhdphr_source_new$lp_mainstem_v3 %in% changes$add$lp_mainstem_v3))
  changes$nhdphr_source_new$superseded <- FALSE
  
  changes$add <- filter(changes$add, !lp_mainstem_v3 %in% changes$nhdphr_source_new$lp_mainstem_v3)

  pass_on$head_nhdpv2_COMID <- paste0("https://geoconnex.us/nhdplusv2/comid/", trimws(format(as.integer(gsub("https://geoconnex.us/nhdplusv2/comid/", "", pass_on$head_nhdpv2_COMID)), scientific = FALSE), "both"))
  pass_on$outlet_nhdpv2_COMID <- paste0("https://geoconnex.us/nhdplusv2/comid/", trimws(format(as.integer(gsub("https://geoconnex.us/nhdplusv2/comid/", "", pass_on$outlet_nhdpv2_COMID)), scientific = FALSE), "both"))

  # bind together changes and get into schema of pass_on
  ms_out <- bind_rows(
    
    select(pass_on, -any_of(c("featuretype", "downstream_mainstem_id", "encompassing_mainstem_basins"))) |>
      hydroloom::st_compatibalize(changes$keep) |>
      mutate(id = as.integer(id),
             name_at_outlet_gnis_id = as.integer(gsub("https://geoconnex.us/usgs/gnis/", "", name_at_outlet_gnis_id))), 
    
    bind_rows(changes$keep,
              # hydroloom::st_compatibalize(changes$deprecate, changes$keep),
              hydroloom::st_compatibalize(changes$add, changes$keep),
              hydroloom::st_compatibalize(changes$nhdphr_source_replace, changes$keep),
              hydroloom::st_compatibalize(changes$nhdphr_source_new, changes$keep)) |>
    mutate(id = as.integer(gsub("https://geoconnex.us/ref/mainstems/", "", reference_mainstem)),
           head_nhdpv2_COMID = ifelse(is.na(head_nhdpv2_COMID), "", 
                                      paste0("https://geoconnex.us/nhdplusv2/comid/", trimws(format(as.integer(head_nhdpv2_COMID), scientific = FALSE), "both"))),
           outlet_nhdpv2_COMID = ifelse(is.na(outlet_nhdpv2_COMID), "", 
                                        paste0("https://geoconnex.us/nhdplusv2/comid/", trimws(format(as.integer(outlet_nhdpv2_COMID), scientific = FALSE), "both"))),
           head_nhdpv2HUC12 = ifelse(is.na(head_nhdpv2HUC12), "", 
                                     paste0("https://geoconnex.us/nhdplusv2/huc12/", head_nhdpv2HUC12)),
           outlet_nhdpv2HUC12 = ifelse(is.na(outlet_nhdpv2HUC12), "", 
                                       paste0("https://geoconnex.us/nhdplusv2/huc12/", outlet_nhdpv2HUC12)),
           lengthkm = round(length, digits = 1),
           totdasqkm = round(totdasqkm, digits = 1),) |> 
      rename(any_of(c(name_at_outlet = "outlet_GNIS_NAME",
                      name_at_outlet_gnis_id = "outlet_GNIS_ID",
                      outlet_drainagearea_sqkm = "totdasqkm",
                      uri = "reference_mainstem",
                      length = "length")))  |>
      # NOTE: `level` (streamlevel) is retained so raw_mainstems can carry it
      # into write_lookups() for precedence ordering of the HR crosswalk.
      # make_clean_mainstems() drops it from the published mainstems schema.
      select(-any_of(c("length", "totdasqkm", "lp_mainstem_v2"))))
  
  # TODO: validate that these have been removed once we are no longer relying on "changes" from v2 to v3
  # remove two duplicates that should not be in here
  ms_out <- ms_out[!(!is.na(ms_out$id) & ms_out$id == 2244483 & !is.na(ms_out$lp_mainstem_v3) & ms_out$lp_mainstem_v3 == 1895461),]
  ms_out <- ms_out[!(!is.na(ms_out$id) & ms_out$id == 1441404 & !is.na(ms_out$lp_mainstem_v3) & ms_out$lp_mainstem_v3 == 2063152),]

  # at this point we do not have mainstem ids for everything -- that is expected.
  
  # verify that we have lp_mainstem_v3 for everything that is not superseded
  stopifnot(!any(!ms_out$superseded & is.na(ms_out$lp_mainstem_v3)))
  stopifnot(!any(!is.na(ms_out$lp_mainstem_v3) & duplicated(ms_out$lp_mainstem_v3)))
  stopifnot(!any(!is.na(ms_out$id) & duplicated(ms_out$id)))

  ms_out
}

# double check that outlets are members of the path they should be.
#' Verify and Correct Mainstem Outlet Assignments
#'
#' Checks that each mainstem's recorded head and outlet IDs are actually members
#' of the correct levelpath in \code{new_net}, fixing mismatches by looking up
#' the true topological outlet via topo-sort; called inside [initialize_mainstems()].
#'
#' @param ms_out \code{sf} data frame from [get_ms_out()].
#' @param new_net \code{sf} data frame of the reference network flowlines.
#'
#' @return \code{ms_out} with corrected \code{outlet_nhdplushr_id} values where needed.
clean_outlet <- function(ms_out, new_net) {

  # pecos outlet fix up
  ms_out$outlet_nhdpv2_COMID[ms_out$lp_mainstem_v3 == "2208010" & !is.na(ms_out$lp_mainstem_v3)] <- "https://geoconnex.us/nhdplusv2/comid/334014"

  check <- sf::st_drop_geometry(ms_out) |>
    filter(!superseded) |>
    select(uri, head_nhdpv2_COMID, outlet_nhdpv2_COMID) |>
    # TODO: create a function to flip URI to id and back
    mutate(head_nhdpv2_COMID = gsub("https://geoconnex.us/nhdplusv2/comid/",
                                               "nhdpv2-",
                                               head_nhdpv2_COMID),
           outlet_nhdpv2_COMID = gsub("https://geoconnex.us/nhdplusv2/comid/",
                                               "nhdpv2-",
                                               outlet_nhdpv2_COMID)) |>
    left_join(select(sf::st_drop_geometry(new_net), id, lp_mainstem_v3), # first join head comid to get levelpath
              by = c("head_nhdpv2_COMID" = "id")) |>
    left_join(filter(select(sf::st_drop_geometry(new_net), id, lp_mainstem_v3), !is.na(lp_mainstem_v3)), # now join by levelpath to get all comids
              by = "lp_mainstem_v3")
  
  check <- group_by(check, lp_mainstem_v3) |>
    # check that one of the ids in the mainstem is the outlet
    mutate(outlet_check = any(id == outlet_nhdpv2_COMID))
  
  # want to make sure that outlet_check is TRUE or NA for all groups
  # 2204387 (Rio Grande): reference network 1.1.2 removed its nhdpv2 outlet,
  # nhdpv2-626220, which the nhdplushr flowlines of the mainstem cover.
  stopifnot(identical(sort(unique(check$lp_mainstem_v3[!(check$outlet_check | is.na(check$outlet_check))])),
                      c("131736", "148774", "2204387")))
  
  get_check <- function(ms_out) {
    sf::st_drop_geometry(ms_out) |>
      filter(!superseded) |>
      select(uri, head_nhdplushr_id, outlet_nhdplushr_id, lengthkm) |>
      distinct() |>
      mutate(head_nhdplushr_id = paste0("nhdphr-", head_nhdplushr_id), outlet_nhdplushr_id = paste0("nhdphr-", outlet_nhdplushr_id)) |>
      # first join to get levelpath
      left_join(select(sf::st_drop_geometry(new_net), id, lp_mainstem_v3), by = c("head_nhdplushr_id" = "id")) |>
      filter(!is.na(lp_mainstem_v3))
  }

  get_dups <- function (x, col) {
    x[x[[col]] %in% x[[col]][duplicated(x[[col]])], ]
  }

  check <- get_check(ms_out)

  dups <- get_dups(check, "lp_mainstem_v3")

  # see #12 -- these are being removed seperately
  # all this validation will be removed in v3.2 when we drop lpv3 completely
  stopifnot(nrow(dups) < 10)

  dups <- group_by(dups, lp_mainstem_v3) |>
    filter(lengthkm == min(lengthkm))

  check <- filter(check, !lp_mainstem_v3 %in% dups$lp_mainstem_v3) |>
    bind_rows(dups) |>
    select(-lengthkm) |>
    # now join by levelpath to get all ids along each path
    left_join(filter(select(sf::st_drop_geometry(new_net), lp_mainstem_v3, id), !is.na(lp_mainstem_v3)), by = "lp_mainstem_v3")
  
  check <- group_by(check, lp_mainstem_v3) |>
    mutate(outlet_check = any(id == outlet_nhdplushr_id))
  
  # expect that all outlet checks are NA or TRUE
  # if not, we need to find the correct outlet from new_net
  tofix <- unique(check$lp_mainstem_v3[!is.na(check$outlet_check) & !check$outlet_check])
  tofix <- tofix[!tofix == 1971028]
  # If this is more than this we need to look into it
  stopifnot(length(tofix) < 75)

  outlets <- dplyr::select(sf::st_drop_geometry(new_net), id, topo_sort, lp_mainstem_v3) |>
    filter(lp_mainstem_v3 %in% tofix) |>
    group_by(lp_mainstem_v3) |>
    arrange(desc(topo_sort)) |> # large are top small are bottom
    filter(row_number() == n()) |> # n() is last row in group (outlet)
    ungroup() |>
    select(outlet_nhdplushr_id = id, lp_mainstem_v3) |>
    mutate(lp_mainstem_v3 = as.numeric(lp_mainstem_v3), outlet_nhdplushr_id = gsub("nhdphr-", "", outlet_nhdplushr_id))

  ms_out_update <- dplyr::rows_update(as.data.frame(ms_out), outlets, by = "lp_mainstem_v3") |> sf::st_sf()

  check <- get_check(ms_out_update) |>
    filter(!lp_mainstem_v3 %in% dups$lp_mainstem_v3) |>
    left_join(filter(select(sf::st_drop_geometry(new_net), lp_mainstem_v3, id), !is.na(lp_mainstem_v3)), by = "lp_mainstem_v3") |>
    group_by(lp_mainstem_v3) |>
    mutate(outlet_check = any(id == outlet_nhdplushr_id))

  # want to make sure that outlet_check is TRUE or NA for all groups
  stopifnot(all(check$outlet_check | check$lp_mainstem_v3 == "1971028")) # columbia river is the only one that spans into v2 from the hr domain
  
  ms_out_update
}

#' Summarize Extra NHDPlusHR-Sourced Mainstems
#'
#' Extracts connectivity-gap mainstems (\code{lp_mainstem_v3 > 7e6}) from the
#' levelpath-assigned network, resolves the most common GNIS name per path, and
#' returns a per-mainstem attribute summary (no geometry) for use in
#' [add_hr_mainstems()].
#'
#' @param new_net_nolp Non-spatial data frame from [get_new_net_nolp()].
#'
#' @return A data frame with one row per extra HR mainstem and columns for name,
#'   head/outlet IDs, length, and drainage area.
get_nhdphr_source_extra <- function(new_net_nolp) {
   ### need to get geometry from new_net for the two nhdphr_source changes sets

  nhdphr_source_extra <-  new_net_nolp |>
    mutate(lp_mainstem_v3 = as.numeric(lp_mainstem_v3)) |>
    filter(lp_mainstem_v3 > 7e6)

  common_name <- select(nhdphr_source_extra, lp_mainstem_v3, gnis_name) |>
    filter(gnis_name != "" & !is.na(gnis_name)) |>
    add_count(lp_mainstem_v3, gnis_name) |>
    group_by(lp_mainstem_v3) |>
    mutate(common_name = gnis_name[n == max(n)][1]) |>
    select(-all_of(c("n", "gnis_name"))) |>
    ungroup() |>
    distinct()
  
  left_join(nhdphr_source_extra, common_name, by = "lp_mainstem_v3") |>
    arrange(desc(topo_sort)) |> # top to bottom
    group_by(lp_mainstem_v3) |>
    summarize(lp_mainstem_v3 = lp_mainstem_v3[1],
              name_at_outlet = gnis_name[n()],
              common_GNIS_NAME = common_name[1],
              head_nhdplushr_id = gsub("nhdphr-", "", id[1]), 
              outlet_nhdplushr_id = gsub("nhdphr-", "", id[n()]),
              lengthkm = sum(length_km),
              outlet_drainagearea_sqkm = total_da_sqkm[1],
              superseded = FALSE)
}


#' Add NHDPlusHR-Sourced Mainstem Geometries
#'
#' @description
#' Handles all mainstems whose geometry must come from the NHDPlusHR reference
#' network rather than NHDPlusV2, covering three categories defined in
#' \code{changes}:
#' \itemize{
#'   \item \code{nhdphr_source_replace} -- existing mainstems whose geometry is
#'     being updated to use the HR source.
#'   \item \code{nhdphr_source_new} -- brand-new mainstems introduced from the
#'     HR domain.
#'   \item \code{nhdphr_source_extra} -- connectivity-gap mainstems
#'     (\code{lp_mainstem_v3 > 7e6}) assembled by [get_nhdphr_source_extra()].
#' }
#' The extra mainstems arrive as an attribute-only summary (no geometry) because
#' \code{get_nhdphr_source_extra} drops geometry via \code{summarize}. This
#' function appends them to \code{ms_out} and then constructs directed
#' LineString geometries for all three categories by collapsing per-flowline
#' geometries from \code{new_net} in parallel.
#'
#' @param ms_out \code{sf} data frame produced by [clean_outlet()], containing
#'   mainstem attributes for all change categories except the extra HR set.
#' @param new_net Reference network \code{sf} object (one row per flowline)
#'   supplying HR-sourced geometries; must contain \code{lp_mainstem_v3} and
#'   \code{reference_mainstem}.
#' @param nhdphr_source_extra Attribute-only data frame (no geometry column)
#'   from [get_nhdphr_source_extra()], summarising the extra HR mainstems
#'   (\code{lp_mainstem_v3 > 7e6}).
#' @param changes Named list of change-set data frames from the targets
#'   pipeline; \code{nhdphr_source_replace} and \code{nhdphr_source_new} are
#'   used here.
#'
#' @return \code{ms_out} with (a) the extra HR mainstems appended and
#'   (b) HR-sourced geometries collapsed from \code{new_net} and written into
#'   the geometry column for all three categories.
add_hr_mainstems <- function(ms_out, new_net, nhdphr_source_extra, changes) {

  # Append the attribute summary of extra HR mainstems (lp_mainstem_v3 > 7e6);
  # they have no geometry yet -- it is assigned below along with the other
  # HR-sourced categories.
  ms_out <- bind_rows(ms_out, nhdphr_source_extra)

  # Coerce to numeric so range-based membership tests work correctly against
  # the numeric lp_mainstem_v3 values in the change sets.
  new_net$lp_mainstem_v3 <- as.numeric(new_net$lp_mainstem_v3)

  # Collect all new_net flowlines belonging to the three HR-sourced categories.
  nhdphr_source <- filter(new_net, lp_mainstem_v3 %in% c(changes$nhdphr_source_replace$lp_mainstem_v3,
                                                         changes$nhdphr_source_new$lp_mainstem_v3,
                                                         nhdphr_source_extra$lp_mainstem_v3)) |>
    mutate(lp_mainstem_v3 = as.numeric(lp_mainstem_v3))

  # Validate that any URI already assigned in ms_out for an HR mainstem matches
  # the reference_mainstem recorded in new_net for the same lp_mainstem_v3.
  # NAs are expected for the newly appended extra mainstems, which have no URI
  # until add_ref_uri() runs in the next step.
  check <- inner_join(select(st_drop_geometry(ms_out), lp_mainstem_v3, uri),
                      select(st_drop_geometry(nhdphr_source), lp_mainstem_v3, uri_update = reference_mainstem),
                      by = "lp_mainstem_v3")

  # a limit to catch this getting out of hand; 19 rows on reference network 1.1.2.
  stopifnot(sum(!(is.na(check$uri) | check$uri == check$uri_update)) < 20)

  # need to check that the tonode is the fromnode of the feature that toid indicates
  # some cross vpu connections have messed up from/tonode entries
  nhdphr_source <- nhdphr_source |>
    left_join(select(
      sf::st_drop_geometry(nhdphr_source), id, tonode_update = fromnode
    ), by = c("toid" = "id"))

  # just being super careful -- see https://code.usgs.gov/wma/nhgf/reference-fabric/reference-network/-/issues/16
  stopifnot(nhdphr_source$lp_mainstem_v3[
    !is.na(nhdphr_source$tonode) & 
      !is.na(nhdphr_source$tonode_update) & 
      nhdphr_source$tonode != nhdphr_source$tonode_update
  ] == c(148852, 148852, 148774, 1009084, 2208010, 2204387))

  nhdphr_source <- nhdphr_source |>
    mutate(tonode = ifelse(!is.na(tonode_update) & tonode_update != tonode, tonode_update, tonode)) |>
    select(-tonode_update)

  update_topo_sort <- select(sf::st_drop_geometry(nhdphr_source), id, fromnode, tonode, divergence) |>
    hydroloom::add_toids(return_dendritic = FALSE) |>
    hydroloom::add_topo_sort() |>
    select(id, topo_sort) |>
    distinct()

  stopifnot(!any(duplicated(update_topo_sort$id)))

  # Sort flowlines headwater-first (desc topo_sort) so collapse_lines produces
  # a directed LineString flowing toward the outlet. Group by mainstem and
  # split into 80 work chunks for balanced parallel processing.
  nhdphr_source <- nhdphr_source |>
    select(-topo_sort) |>
    left_join(update_topo_sort, by = "id") |>
    select(lp_mainstem_v3, topo_sort) |>
    arrange(desc(topo_sort)) |>
    group_by(lp_mainstem_v3) |>
    group_split(.keep = TRUE) |>
    split_number_chunks(80)

  # Spin up 8 parallel workers; on.exit ensures cleanup even if an error occurs.
  cl <- parallel::makeCluster(8)

  on.exit(parallel::stopCluster(cl))

  # Capture the ordered lp_mainstem_v3 identifiers before collapse_lines
  # flattens the nested list structure and discards the grouping keys.
  ids <- do.call(c, lapply(nhdphr_source, \(x) unique(do.call(c, lapply(x, \(y) y$lp_mainstem_v3)))))

  # Collapse each mainstem's flowline segments into a single LineString in parallel.
  nhdphr_source <- do.call(c, pbapply::pblapply(nhdphr_source, collapse_lines, cl = cl))

  # Pair each collapsed geometry with its mainstem identifier.
  nhdphr_source <- st_sf(lp_mainstem_v3 = ids,
                         geom = nhdphr_source)

  # Write new geometries back into ms_out by position, matched on lp_mainstem_v3.
  ms_out$geom[match(nhdphr_source$lp_mainstem_v3, ms_out$lp_mainstem_v3)] <- nhdphr_source$geom

  # https://github.com/internetofwater/ref_rivers/issues/18
  hr_lps <- filter(new_net, source == "nhdphr")$lp_mainstem_v3
  
  hr_lps <- hr_lps[!hr_lps %in% c(
    37504, 505462, 1009084, 2204387, 
    2208010, 148774, 148852, 1971028, 
    1995634, 104159, 1760467)]

  hr_head_patch <- filter(sf::st_drop_geometry(new_net), !is.na(lp_mainstem_v3) & lp_mainstem_v3 %in% hr_lps) |>
    arrange(desc(topo_sort)) |> # sorts top to bottom
    select(id, lp_mainstem_v3) |>
    group_by(lp_mainstem_v3) |>
    mutate(id = gsub("nhdphr-", "", id)) |>
    mutate(head_nhdplushr_id = id[1], outlet_nhdplushr_id = id[n()]) |>
    select(lp_mainstem_v3, head_nhdplushr_id, outlet_nhdplushr_id) |>
    distinct() |>
    ungroup()

  # use update here so we get anything that's out of sync with the new_net updated and correct
  ms_out <- dplyr::rows_update(as.data.frame(ms_out), hr_head_patch, by = "lp_mainstem_v3", unmatched = "ignore") |> sf::st_sf()

  ms_out <- fix_hr_replace_names(ms_out, new_net, changes)

  ms_out
}

#' Recompute Names for Reviewed NHDPlusHR Replacements
#'
#' Replacement rows listed in the changelog had their path changed in review,
#' but the v3 summary carries their v2 names. Takes the name nearest the
#' outlet and the name covering the most length from the \code{new_net}
#' flowlines on each path. \code{new_net} has no GNIS ids, so an id is kept
#' only where its name is unchanged.
#'
#' @param ms_out \code{sf} data frame from [add_hr_mainstems()].
#' @param new_net Reference network with \code{topo_sort}, \code{gnis_name}
#'   and \code{length_km}.
#' @param changes Named list of change-set data frames.
#'
#' @return \code{ms_out} with \code{name_at_outlet}, \code{common_GNIS_NAME},
#'   their GNIS ids and \code{outlet_drainagearea_sqkm} updated on the
#'   reviewed replacement rows.
fix_hr_replace_names <- function(ms_out, new_net, changes) {

  i <- which(!ms_out$superseded &
               ms_out$uri %in% changes$changelog$reference_mainstem &
               ms_out$lp_mainstem_v3 %in% changes$nhdphr_source_replace$lp_mainstem_v3)

  net_names <- filter(sf::st_drop_geometry(new_net), lp_mainstem_v3 %in% ms_out$lp_mainstem_v3[i]) |>
    mutate(gnis_name = ifelse(gnis_name == "", NA, gnis_name)) |>
    arrange(desc(topo_sort)) |> # top to bottom, as for outlet_nhdplushr_id
    group_by(lp_mainstem_v3) |>
    summarize(outlet_name = last(gnis_name[!is.na(gnis_name)], default = NA),
              primary_name = {
                km <- tapply(length_km, gnis_name, sum)
                if (length(km) == 0) NA_character_ else names(km)[which.max(km)]
              },
              # an outlet reach can carry the area of the river or lake it
              # joins; take the area above a >10x jump in the last two flowlines
              da = {
                k <- n()
                jump <- which(total_da_sqkm[-1] > 10 * total_da_sqkm[-k]) + 1
                jump <- jump[jump >= k - 1]
                if (length(jump) == 0) total_da_sqkm[k] else total_da_sqkm[min(jump) - 1]
              })

  n <- net_names[match(ms_out$lp_mainstem_v3[i], net_names$lp_mainstem_v3), ]

  # NHD has no name on the outlet path; keep what the summary had
  n$outlet_name <- coalesce(n$outlet_name, ms_out$name_at_outlet[i])
  n$primary_name <- coalesce(n$primary_name, ms_out$common_GNIS_NAME[i])

  same <- function(a, b) coalesce(a == b, is.na(a) & is.na(b))

  # a headwater extension leaves the outlet name alone; keep the primary name
  # rather than let a longer reach across the border rename the river
  keep <- same(n$outlet_name, ms_out$name_at_outlet[i]) & !is.na(ms_out$common_GNIS_NAME[i])
  n$primary_name[keep] <- ms_out$common_GNIS_NAME[i][keep]

  ms_out$name_at_outlet_gnis_id[i][!same(n$outlet_name, ms_out$name_at_outlet[i])] <- NA
  ms_out$common_GNIS_ID[i][!same(n$primary_name, ms_out$common_GNIS_NAME[i])] <- NA
  ms_out$name_at_outlet[i] <- n$outlet_name
  ms_out$common_GNIS_NAME[i] <- n$primary_name
  ms_out$outlet_drainagearea_sqkm[i] <- coalesce(round(n$da, digits = 1), ms_out$outlet_drainagearea_sqkm[i])

  ms_out
}

#' Assign Reference URIs to Mainstems by Headwater Match
#'
#' Looks up existing reference mainstem IDs by matching NHDPlusV2 and
#' NHDPlusHR headwater IDs, then constructs the full geoconnex URI for each
#' mainstem; called inside [initialize_mainstems()].
#'
#' @param ms_out \code{sf} data frame from [add_hr_mainstems()].
#' @param ref_rivers \code{sf} data frame of existing reference mainstems supplying the id lookup.
#' @param drop_ms Character vector of mainstem URIs being superseded this run.
#'
#' @return \code{ms_out} with \code{uri} populated for all rows.
add_ref_uri <- function(ms_out, ref_rivers, drop_ms) {
   # there are duplcate headwaters in superseded mainstems
  stopifnot(!any(is.na(ref_rivers$id[ref_rivers$superseded])))

  # remove them
  ms_lookup <- sf::st_drop_geometry(ref_rivers) |>
    filter(!superseded) |>
    select(id, head_nhdpv2_COMID, head_nhdplushr_id) |>
    mutate(id = as.integer(id))

  # nodups
  stopifnot(!any(ms_lookup$head_nhdpv2_COMID != "" & duplicated(ms_lookup$head_nhdpv2_COMID)))

  ms_out$row <- seq_len(nrow(ms_out))

  ms_out$head_nhdpv2_COMID[is.na(ms_out$head_nhdpv2_COMID)] <- ""

  # need to get mainstem ids for every na id in ms_out
  nhdpv2_source <- dplyr::rows_patch(
    as.data.frame(ms_out[ms_out$head_nhdpv2_COMID != "",]), 
    filter(select(ms_lookup, id, head_nhdpv2_COMID), head_nhdpv2_COMID != ""),
    by = "head_nhdpv2_COMID"
  ) |> sf::st_sf()

  nhdphr_source <- dplyr::rows_patch(
    as.data.frame(ms_out[ms_out$head_nhdpv2_COMID == "",]), 
    select(filter(ms_lookup, head_nhdpv2_COMID == ""), id, head_nhdplushr_id),
    by = "head_nhdplushr_id", unmatched = "ignore"
  ) |> sf::st_sf()

  stopifnot(nrow(ms_out) == nrow(nhdphr_source) + nrow(nhdpv2_source))

  ms_out <- bind_rows(nhdpv2_source, nhdphr_source) |>
    arrange(row) |>
    select(-row)

  ms_out$uri <- paste0("https://geoconnex.us/ref/mainstems/", ms_out$id)

  stopifnot(all(ref_rivers$uri %in% ms_out$uri | ref_rivers$uri %in% drop_ms))

  ms_out
}


#' Join Downstream Mainstem Topology and Remove Orphans
#'
#' Attaches downstream levelpath relationships from \code{new_dm} to each
#' mainstem, removes newly introduced mainstems that lack valid downstream
#' connections, and computes the full \code{down_levelpaths} chain via
#' [add_dm()]; called inside [initialize_mainstems()].
#'
#' @param ms_out \code{sf} data frame from [add_ref_uri()].
#' @param new_dm Two-column data frame from [get_new_dm()] (\code{lp_mainstem_v3}, \code{dnlpv3}).
#' @param ref_rivers \code{sf} data frame of existing reference mainstems used for coverage checks.
#' @param drop_ms Character vector of mainstem URIs being superseded this run.
#'
#' @return \code{ms_out} with \code{down_levelpaths} populated and orphaned rows removed.
add_dn_ms <- function(ms_out, new_dm, ref_rivers, drop_ms) {
  ms_out <- left_join(ms_out, new_dm, by = c("lp_mainstem_v3")) |>
    mutate(levelpathi = lp_mainstem_v3, dnlevelpat = ifelse(is.na(dnlpv3), 0, dnlpv3))
  
  ms_out$dnlevelpat[!is.na(ms_out$outlet_nhd_permid) & ms_out$outlet_nhd_permid %in% c("155395996", "a9ee0d00-22f4-44eb-a3d9-e95446a6bac6")] <- 0
  
  missing <- ms_out[!(ms_out$dnlevelpat == 0 | ms_out$dnlevelpat %in% ms_out$levelpathi),]
  
  to_remove <- missing$levelpathi
  
  # we are going to remove the missing ones -- also need anything going to them
  more <- new_dm$lp_mainstem_v3[new_dm$dnlpv3 %in% to_remove]
  
  while(length(more) > 0) {
    to_remove <- c(to_remove, more)
    more <- new_dm$lp_mainstem_v3[new_dm$dnlpv3 %in% more]
  }
  
  # a candidate that is not in new_dm was cut away by the disconnect removal in
  # get_new_net_nolp(); it only looks terminal, so it goes too.
  remove <- filter(ms_out, lp_mainstem_v3 < 7e6 &
    (lp_mainstem_v3 %in% to_remove | !lp_mainstem_v3 %in% new_dm$lp_mainstem_v3) &
    is.na(id)) # Don't remove where a mainstem id has already been set!
  
  # sf::write_sf(remove, "temp.gpkg", "remove_2")
  
  ms_out <- filter(ms_out, !lp_mainstem_v3 %in% remove$lp_mainstem_v3)
  
  stopifnot(all(ref_rivers$uri %in% ms_out$uri | ref_rivers$uri %in% drop_ms))
  
  # See #13
  stopifnot(sum(!(ms_out$dnlevelpat == 0 | ms_out$dnlevelpat %in% ms_out$levelpathi)) < 100)
  
  ms_out$dnlevelpat[!(ms_out$dnlevelpat == 0 | ms_out$dnlevelpat %in% ms_out$levelpathi)] <- 0
  
  new_down <- add_dm(ms_out[!ms_out$superseded,])[["down_levelpaths"]]
  new_down[is.na(new_down)] <- ""

  ms_out$down_levelpaths <- ""
  
  ms_out$down_levelpaths[!ms_out$superseded] <- new_down

  ms_out
}

#' Assign IDs to New Mainstems from Available ID Space
#'
#' Identifies gaps in the current mainstem ID sequence and assigns them to any
#' rows still lacking an ID; currently asserts that no unassigned rows exist
#' (assignment logic is stubbed out pending future use).
#'
#' @param ms_out \code{sf} data frame from [add_dn_ms()].
#'
#' @return \code{ms_out} unchanged (stops if any IDs are missing).
assign_new_ms_ids <- function(ms_out) {

  # some ids that need to be updated so we can get down mainstem later on.
  available <- seq(min(ms_out$id, na.rm = TRUE), max(ms_out$id, na.rm = TRUE))
  available <- available[!available %in% ms_out$id[!is.na(ms_out$id)]]

  # these need to have mainstem ids assigned  
  update <- is.na(ms_out$id)
  
  # not setup to update right now!
  stopifnot(!any(update))

  # ms_out$id[update] <- sample(available, sum(update))
  
  # ms_out$uri[update] <- paste0("https://geoconnex.us/ref/mainstems/", ms_out$id[update])

  ms_out
}

#' Add Downstream Mainstem URI Column
#'
#' Joins each mainstem's \code{uri} back onto the dataset keyed by
#' \code{lp_mainstem_v3} to populate the \code{downstream_mainstem_id} column;
#' the final topology step called inside [initialize_mainstems()].
#'
#' @param ms_out \code{sf} data frame from [assign_new_ms_ids()].
#'
#' @return \code{ms_out} with \code{downstream_mainstem_id} populated.
add_dm_ms_id <- function(ms_out) {
  dm <- select(st_drop_geometry(ms_out), 
    downstream_mainstem_id = uri, lp_mainstem_v3) |>
    filter(!is.na(lp_mainstem_v3)) |>
    distinct()
  
  stopifnot(!any(duplicated(dm$lp_mainstem_v3)))
  
  left_join(ms_out, dm, by = c("dnlpv3" = "lp_mainstem_v3"))

}

#' Apply Final Schema, Formatting, and CRS to Mainstems
#'
#' Selects and renames columns to the output schema, constructs geoconnex URIs
#' for GNIS name IDs, corrects geometry-derived lengths, enforces EPSG:4326,
#' and replaces remaining NAs with empty strings; called by [make_mainstems()].
#'
#' @param ms_out \code{sf} data frame from [initialize_mainstems()].
#'
#' @return A publication-ready \code{sf} data frame in EPSG:4326.
make_clean_mainstems <- function(ms_out) {
  ms_out <- ms_out |>
    mutate(type = "['https://www.opengis.net/def/schema/hy_features/hyf/HY_FlowPath', 'https://www.opengis.net/def/schema/hy_features/hyf/HY_WaterBody']",
           primary_name = common_GNIS_NAME,
           primary_name_gnis_id = common_GNIS_ID,
           head_nhdpv2_COMID = head_nhdpv2_COMID,
           outlet_nhdpv2_COMID = outlet_nhdpv2_COMID,
           head_nhdpv2HUC12 = head_nhdpv2HUC12,
           outlet_nhdpv2HUC12 = outlet_nhdpv2HUC12,
           superseded = ifelse(is.na(superseded), FALSE, superseded)) |>
    mutate(new_mainstemid = ifelse(new_mainstemid == "NA", "", new_mainstemid)) |>
    select(id, uri,
           featuretype = type,
           downstream_mainstem_id,
           encompassing_mainstem_basins = down_levelpaths,
           name_at_outlet, 
           name_at_outlet_gnis_id, 
           primary_name, primary_name_gnis_id,
           lengthkm, outlet_drainagearea_sqkm,
           head_nhdpv2_COMID, outlet_nhdpv2_COMID, 
           head_nhdplushr_id, outlet_nhdplushr_id,
           head_nhd_permid, outlet_nhd_permid,
           head_nhdpv2HUC12, outlet_nhdpv2HUC12, 
           head_rf1ID, outlet_rf1ID, 
           head_nhdpv1_COMID, outlet_nhdpv1_COMID, 
           head_2020HUC12, outlet_2020HUC12,
           superseded, new_mainstemid) |>
    mutate(id = as.character(id))

  length <- as.numeric(units::set_units(sf::st_length(ms_out), "km"))

  ms_out$lengthkm <- ifelse(ms_out$lengthkm < length, length, ms_out$lengthkm)

  ms_out$primary_name_gnis_id <- ifelse(is.na(ms_out$primary_name_gnis_id), "", paste0("https://geoconnex.us/usgs/gnis/", ms_out$primary_name_gnis_id))
  ms_out$name_at_outlet_gnis_id <- ifelse(is.na(ms_out$name_at_outlet_gnis_id), "", paste0("https://geoconnex.us/usgs/gnis/", ms_out$name_at_outlet_gnis_id))
 
  ms_out <- mutate_if(ms_out, is.character, ~tidyr::replace_na(.,""))
  
  if(sf::st_crs(ms_out) != sf::st_crs(4326))
    ms_out <- sf::st_transform(ms_out, 4326)
  
  ms_out
}