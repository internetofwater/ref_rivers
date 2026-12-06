#' Downstream mainstem of every live mainstem, from the reference network
#'
#' Follows `toid` in the reference network from each live mainstem's outlet
#' flowline (NHDPlusHR outlet where there is one, NHDPlusV2 otherwise) to the
#' first flowline on another live mainstem. Which mainstem a flowline is on
#' comes from this build's lookups, not from the reference network.
#'
#' @param ms mainstems table
#' @param hr_lookup,v2_lookup paths to `nhdphr_lookup.csv` and
#'   `nhdpv2_lookup.csv` from [write_lookups()]
#' @param ref_net path to the reference network geopackage
#' @return character vector, one per row of `ms`: the receiving mainstem's
#'   uri, `""` where the walk reaches the end of the network, `NA` for a
#'   superseded row or an outlet that is not in the reference network
walk_downstream <- function(ms, hr_lookup, v2_lookup, ref_net) {
  net <- sf::read_sf(ref_net, query = "SELECT id, toid FROM reference_network")
  hr <- readr::read_csv(hr_lookup, col_types = "c-c")
  v2 <- readr::read_csv(v2_lookup, col_types = "cc")
  live <- !ms$superseded

  own <- c(hr$uri, v2$uri)[match(net$id, c(paste0("nhdphr-", hr$nhdplushr_id),
                                           paste0("nhdpv2-", v2$comid)))]
  own[!own %in% ms$uri[live]] <- NA
  to <- match(net$toid, net$id)

  cur <- match(paste0("nhdphr-", ms$outlet_nhdplushr_id), net$id)
  v <- is.na(cur)
  cur[v] <- match(paste0("nhdpv2-", sub(".*/", "", ms$outlet_nhdpv2_COMID[v])), net$id)
  cur[!live] <- NA

  res <- rep(NA_character_, nrow(ms))
  open <- !is.na(cur)
  steps <- 0L
  while (any(open)) {
    stopifnot((steps <- steps + 1L) <= nrow(net)) # a cycle in toid
    cur[open] <- to[cur[open]]
    end <- open & is.na(cur)
    res[end] <- ""
    open <- open & !end
    hit <- open & !is.na(own[cur]) & own[cur] != ms$uri
    res[hit] <- own[cur][hit]
    open <- open & !hit
  }
  res
}

#' Set `downstream_mainstem_id` and `encompassing_mainstem_basins` from the
#' reference network
#'
#' Replaces `downstream_mainstem_id` with the result of [walk_downstream()]
#' on every live row whose outlet is in the reference network, then rebuilds
#' `encompassing_mainstem_basins` (the downstream chain, nearest first) on
#' every live row. Superseded rows are not changed.
#'
#' @inheritParams walk_downstream
#' @return `ms` with the two columns updated
link_mainstems <- function(ms, hr_lookup, v2_lookup, ref_net) {
  walk <- walk_downstream(ms, hr_lookup, v2_lookup, ref_net)
  set <- !is.na(walk)
  ms$downstream_mainstem_id[set] <- walk[set]

  live <- !ms$superseded
  dn <- match(ms$downstream_mainstem_id, ms$uri)
  stopifnot(!ms$superseded[dn[live & !is.na(dn)]])
  chain <- rep("", nrow(ms))
  cur <- ifelse(live, dn, NA)
  steps <- 0L
  while (any(open <- !is.na(cur))) {
    stopifnot((steps <- steps + 1L) <= nrow(ms)) # a cycle in the links
    chain[open] <- paste0(chain[open], ifelse(chain[open] == "", "'", ", '"),
                          ms$uri[cur[open]], "'")
    cur <- dn[cur]
  }
  ms$encompassing_mainstem_basins[live] <-
    ifelse(chain[live] == "", "", paste0("[", chain[live], "]"))
  ms
}
