# headwater_type: what a mainstem starts from. "headwater" where nothing
# flows to its head flowline, "divergence" where the head flowline is the
# minor path of a flow split (divergence 2), and the value in `manual` for
# the mainstems listed there (those that leave a large waterbody). The
# NHDPlusV2 head is tested against eNHD v3 where the mainstem has one, the
# NHDPlusHR head against the reference network otherwise, and the NHD head
# against the NHD-3DHP flow network where it has neither. Blank on
# superseded rows.
add_headwater_type <- function(ms, enhd_v3, ref_net, nhd_net,
                               manual = "data/review/headwater_type_v3_4.csv") {
  e <- arrow::read_parquet(enhd_v3, col_select = c("comid", "tocomid", "divergence"))
  n <- sf::read_sf(ref_net, query = "SELECT id, toid, divergence FROM reference_network")
  cls <- function(div, inflow) ifelse(div == 2, "divergence", ifelse(inflow, "inflow", "headwater"))

  v2 <- match(as.numeric(sub(".*/", "", ms$head_nhdpv2_COMID)), e$comid)
  hr <- match(paste0("nhdphr-", ms$head_nhdplushr_id), n$id)
  # NHD-only heads: the 3DHP flow network has no divergence column; a head that
  # only downmain = FALSE edges arrive at is the minor path of a divergence.
  d <- data.table::fread(nhd_net, colClasses = "character")
  d <- data.frame(from = norm_pid(d$from_permanent_identifier),
                  to = norm_pid(d$to_permanent_identifier), main = d$downmain == "TRUE")
  pid <- norm_pid(ms$head_nhd_permid)
  nhd <- ifelse(pid %in% d$to[d$main], "inflow", ifelse(pid %in% d$to, "divergence",
                ifelse(pid %in% d$from, "headwater", "")))
  type <- ifelse(!is.na(v2), cls(e$divergence[v2], e$comid[v2] %in% e$tocomid),
                 ifelse(!is.na(hr), cls(n$divergence[hr], n$id[hr] %in% n$toid), nhd))

  m <- read.csv(manual, colClasses = "character")
  i <- match(paste0("https://geoconnex.us/ref/mainstems/", m$mainstem), ms$uri)
  stopifnot(!anyNA(i), !ms$superseded[i])
  type[i] <- m$headwater_type
  type[ms$superseded] <- ""

  # a head with inflow that is not a divergence has to be in `manual`
  stopifnot(!anyNA(type), type != "inflow")

  ms$headwater_type <- type
  dplyr::relocate(ms, headwater_type, .after = new_mainstemid)
}
