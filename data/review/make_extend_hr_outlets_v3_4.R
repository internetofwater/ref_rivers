# Writes data/review/extend_hr_outlets_v3_4.csv: 13 mainstems whose
# outlet_nhdplushr_id stops above the confluence. The new outlet is the last
# flowline on the NHDPlusHR main downstream path from the published outlet
# that is on no mainstem in out/nhdphr_lookup.csv (the flowline above another
# mainstem's, or the end of the network for 1887611).
#
# The 13 were chosen by hand (plan_hr_head_alignment.md step 6): mainstems of
# reference network 1.1.1 that lost flowlines below their outlet, less the 11
# whose NHDPlusHR path joins a mainstem their NHDPlusV2 outlet does not.
#
# Run once, from the repository root, against the build before the file
# existed:  Rscript data/review/make_extend_hr_outlets_v3_4.R
source("R/write_output.R")
ids <- c(2095618, 2217243, 1885780, 1887611, 1468181, 2000294, 2510087,
         2530781, 456696, 1997995, 70052, 2218991, 2055225)
ms <- sf::st_drop_geometry(targets::tar_read(mainstems))
ms <- ms[match(ids, ms$id), c("uri", "outlet_nhdplushr_id")]
net <- build_hr_network(targets::tar_read(hr_net))
hl <- data.table::fread("out/nhdphr_lookup.csv", colClasses = "character")
owned <- net$id %in% hl$nhdplushr_id
new <- vapply(ms$outlet_nhdplushr_id, function(o) {
  cur <- match(o, net$id)
  while (!is.na(nxt <- net$succ[cur]) && !owned[nxt]) cur <- nxt
  net$id[cur]
}, character(1))
stopifnot(new != ms$outlet_nhdplushr_id)
write.csv(data.frame(uri = ms$uri, was_outlet_nhdplushr_id = ms$outlet_nhdplushr_id,
                     outlet_nhdplushr_id = new),
          "data/review/extend_hr_outlets_v3_4.csv", row.names = FALSE, quote = FALSE)
