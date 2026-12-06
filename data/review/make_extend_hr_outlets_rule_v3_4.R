# Writes data/review/extend_hr_outlets_rule_v3_4.csv: mainstems whose
# outlet_nhdplushr_id moves down flowlines that are on no live mainstem, by
# rule and without row-by-row review (issues #36, #37).
#
# The gap below an outlet is the run of flowlines on no live mainstem, found
# by following toid in the reference network from the outlet to the next
# live mainstem or the end of the network. Which mainstem a flowline is on
# comes from out/nhdphr_lookup.csv and out/nhdpv2_lookup.csv.
#
# Rule:
# - a mainstem is extended when its gap length, not counting flowlines with
#   feature_type "Waterbody Connector", is within 10% of lengthkm;
# - a flowline in more than one mainstem's gap goes to the mainstem with the
#   larger outlet drainage area (ties by uri), whether or not that mainstem
#   is extended; a mainstem is extended down to the first flowline it does
#   not get, or the first NHDPlusV2 flowline;
# - rows whose new outlet is not on the NHDPlusHR main downstream path from
#   the old outlet are left out;
# - 2639852 and 8280 are left out. Their old outlet is on a branch off the
#   NHDPlusHR main path, and the main path from head to new outlet crosses a
#   flowline of a larger mainstem (1999555, 1897348), so the extension left
#   their lookup rows in two pieces (validate_lookups, hr_not_one_path).
#
# Run once, from the repository root, against the build before the file
# existed:  Rscript data/review/make_extend_hr_outlets_rule_v3_4.R
suppressPackageStartupMessages(library(data.table))
source("R/write_output.R")
ms <- as.data.table(sf::st_drop_geometry(targets::tar_read(mainstems)))
live <- ms[superseded == FALSE & !is.na(outlet_nhdplushr_id) & outlet_nhdplushr_id != ""]
n <- as.data.table(sf::read_sf("data/reference_network/reference_network_1.1.1.gpkg",
  query = "SELECT id, toid, length_km, source, feature_type FROM reference_network"))
hl <- fread("out/nhdphr_lookup.csv", colClasses = "character")
v2 <- fread("out/nhdpv2_lookup.csv", colClasses = "character")
key <- sub("^[a-z0-9]+-", "", n$id)
n[, own := fifelse(source == "nhdphr", hl$uri[match(key, hl$nhdplushr_id)], v2$uri[match(key, v2$comid)])]
n[!own %in% ms[superseded == FALSE, uri], own := NA]
n[, to := match(toid, id)]

# walk down from each outlet, collecting the flowlines on no live mainstem
cur <- match(paste0("nhdphr-", live$outlet_nhdplushr_id), n$id)
open <- !is.na(cur); gap <- list(); i <- 0L
while (any(open)) {
  i <- i + 1L; stopifnot(i < 20000L)
  cur[open] <- n$to[cur[open]]
  open <- open & !is.na(cur)
  o <- n$own[cur]
  open <- open & !(!is.na(o) & o != live$uri)
  g <- which(open & is.na(o))
  if (length(g)) gap[[i]] <- data.table(uri = live$uri[g], fl = cur[g], step = i)
}
gap <- rbindlist(gap)
gap[, `:=`(km = n$length_km[fl], wb = n$feature_type[fl] %in% "Waterbody Connector",
           hr = n$source[fl] == "nhdphr")]
j <- match(gap$uri, live$uri)
gap[, `:=`(lengthkm = live$lengthkm[j], da = fcoalesce(live$outlet_drainagearea_sqkm[j], -1))]

qualifies <- gap[, .(ok = sum(km[!wb]) <= 0.1 * lengthkm[1]), by = uri][ok == TRUE, uri]
win <- gap[order(fl, -da, uri)][, .(uri = uri[1]), by = fl]
gap[, won := uri == win$uri[match(fl, win$fl)]]
setorder(gap, uri, step)
gap[, keep := cumsum(!won | !hr) == 0, by = uri]
ext <- gap[keep & uri %in% qualifies]
stopifnot(!anyDuplicated(ext$fl))
out <- ext[, .(n = .N, outlet_nhdplushr_id = sub("^nhdphr-", "", n$id[fl[.N]])), by = uri]
out[, was_outlet_nhdplushr_id := live$outlet_nhdplushr_id[match(uri, live$uri)]]

# keep rows whose new outlet is on the NHDPlusHR main path below the old one
net <- build_hr_network(targets::tar_read(hr_net))
at <- match(out$was_outlet_nhdplushr_id, net$id)
to <- match(out$outlet_nhdplushr_id, net$id)
reached <- rep(FALSE, nrow(out))
for (k in seq_len(max(out$n) + 5L)) {
  at <- net$succ[at]
  reached <- reached | (!is.na(at) & !is.na(to) & at == to)
}
cat(nrow(out), "extensions by rule;", sum(!reached), "left out, not on the NHDPlusHR main path\n")
out <- out[reached & !sub(".*/", "", uri) %in% c("2639852", "8280")]
stopifnot(!out$uri %in% fread("data/review/extend_hr_outlets_v3_4.csv")$uri)
fwrite(out[, .(uri, was_outlet_nhdplushr_id, outlet_nhdplushr_id)],
       "data/review/extend_hr_outlets_rule_v3_4.csv")
