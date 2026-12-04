# Proposes data/review/ref_net_lp_patch.csv: NHDPlusV2 flowlines of the pinned
# reference network whose lp_mainstem_v3 is not the eNHD v3 levelpathi this
# project pins (enhd_v3). Reference network 1.1.1 was built from a different
# eNHD attribute file and differs on 50 flowlines, which leaves mainstem
# 2547827 with no flowlines. read_ref_net() applies the file.
#   Rscript data/review/make_ref_net_lp_patch.R
# Rerun when the reference network pin moves. No rows means no patch is needed.
library(targets)
source("R/get_data.R")
e <- arrow::read_parquet(tar_read(enhd_v3), col_select = c("comid", "levelpathi"))
n <- sf::read_sf(get_ref_network_1(), query =
  "SELECT id, lp_mainstem_v3 FROM reference_network WHERE source = 'nhdpv2'")
lp <- e$levelpathi[match(as.numeric(sub("nhdpv2-", "", n$id)), e$comid)]
stopifnot(!anyNA(lp))
bad <- which(is.na(n$lp_mainstem_v3) | as.numeric(n$lp_mainstem_v3) != lp)
ms <- sf::st_drop_geometry(get_mainstem_summary_v3(tar_read(mainstems_v3)))
out <- data.frame(id = n$id[bad], lp_mainstem_v3 = lp[bad],
                  reference_mainstem = ms$reference_mainstem[match(lp[bad], ms$lp_mainstem_v3)])
write.csv(out[order(out$lp_mainstem_v3, out$id), ], "data/review/ref_net_lp_patch.csv",
          row.names = FALSE, na = "")
print(table(out$lp_mainstem_v3, out$reference_mainstem, useNA = "ifany"))
