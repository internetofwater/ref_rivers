# Proposes data/review/hold_extra_flowlines_v3_4.csv: the flowlines of the
# connectivity-gap mainstems (data/review/deprecated_lookup.csv) whose extent
# would otherwise move with the pinned reference network. validate_ms_inputs()
# gives each of those mainstems every flowline on the network levelpath of its
# head, and reference network 1.1.2 ends three of those levelpaths at a
# different flowline than 1.1.1 did. The file lists, per head, the flowlines
# the levelpath had in 1.1.1, so the mainstem keeps them whatever the pinned
# network's levelpaths are. Only flowline ids are stored, no levelpath values.
#   Rscript data/review/make_hold_extra_flowlines_v3_4.R <reference_network_1.1.1.gpkg>
# Not meant to be rerun: it needs the 1.1.1 file, which is no longer pinned.
# TODO remove the hold (this script, the csv and the block that reads it in
# validate_ms_inputs()) once a reference network release gives these heads
# the same levelpath extent again, or once these mainstems are defined by
# head and outlet rather than by network levelpath.
source("R/get_data.R")
q <- "SELECT id, levelpath, lp_mainstem_v3 FROM reference_network WHERE source = 'nhdphr'"
old <- sf::read_sf(commandArgs(TRUE)[1], query = q)
new <- sf::read_sf(get_ref_network_1(), query = q)
seed <- paste0("nhdphr-", format(read.csv("data/review/deprecated_lookup.csv")$head_nhdplushr_id,
                                 trim = TRUE, scientific = FALSE))
seed <- unique(seed[seed %in% new$id[is.na(new$lp_mainstem_v3)]])
stopifnot(seed %in% old$id)
path <- function(net, s) sort(net$id[net$levelpath == net$levelpath[net$id == s]])
out <- do.call(rbind, lapply(seed, \(s) {
  a <- path(old, s)
  if (identical(a, path(new, s))) return(NULL)
  stopifnot(a %in% new$id)
  data.frame(head_nhdplushr_id = sub("nhdphr-", "", s), nhdplushr_id = sub("nhdphr-", "", a))
}))
write.csv(out, "data/review/hold_extra_flowlines_v3_4.csv", row.names = FALSE, quote = TRUE)
cat(length(seed), "heads checked\n"); print(table(out$head_nhdplushr_id))
