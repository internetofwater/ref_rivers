# Writes data/review/great_lakes_v3_4.csv: the reference network flowlines of
# the nine Great Lakes mainstems reviewed for v3.4 (issue #34).
#
# Five connecting channels, each the downstream trace (toid) from its lake
# outlet flowline to the network terminal: Saint Marys, Saint Clair, Detroit,
# Niagara, Saint Lawrence. The trace from Lake Huron is split at Lake Saint
# Clair; the flowlines across the lake belong to no mainstem.
# Four tributaries, each what is left of the mainstem that carried the channel
# in v3.3: Waiska River, Black River, Tonawanda Creek, Oswegatchie River.
#
# Run from the repo root: Rscript data/review/make_great_lakes_v3_4.R

library(sf)
library(dplyr)

net <- st_read(targets::tar_read(ref_net_v1), quiet = TRUE, query =
  "SELECT id, toid, gnis_name, levelpath, reference_mainstem, length_km, total_da_sqkm
   FROM reference_network
   WHERE vector_proc_unit IN ('0420','0409','0427','0429')") |>
  st_drop_geometry()
net$ms <- sub("https://geoconnex.us/ref/mainstems/", "", net$reference_mainstem)

top_of <- function(x) x$id[!x$id %in% x$toid]
# lake outlets: the level path can run on upstream into a small stream
lake <- function(x) filter(x, total_da_sqkm > 50000)

trace <- function(start) {
  stopifnot(length(start) == 1)
  out <- character(0)
  cur <- start
  while (!is.na(cur) && cur %in% net$id) {
    out <- c(out, cur)
    cur <- net$toid[match(cur, net$id)]
  }
  out
}

# v3.3 mainstem flowlines not on the channel, ordered head to outlet
remainder <- function(ms_id, channel) {
  x <- net[net$ms %in% ms_id & !net$id %in% channel, ]
  ids <- trace(top_of(x))
  ids <- ids[seq_len(min(which(ids %in% channel)) - 1)]
  stopifnot(setequal(ids, x$id))
  ids
}

saint_marys <- trace(top_of(lake(filter(net, levelpath == "042032336"))))
huron_erie <- trace(top_of(lake(filter(net, levelpath == "04095892"))))
niagara <- trace(top_of(filter(net, ms == "2323096")))
saint_lawrence <- trace(top_of(lake(filter(net, levelpath == "042948219", is.na(ms)))))

nm <- net$gnis_name[match(huron_erie, net$id)]
saint_clair <- huron_erie[seq_len(max(which(nm %in% "Saint Clair River")))]
detroit <- huron_erie[min(which(nm %in% "Detroit River")):length(huron_erie)]

members <- list(
  "Saint Marys River" = saint_marys,
  "Waiska River" = remainder("2043035", saint_marys),
  "Saint Clair River" = saint_clair,
  "Detroit River" = detroit,
  "Black River" = remainder("2055084", huron_erie),
  "Niagara River" = niagara,
  "Tonawanda Creek" = remainder("2078322", niagara),
  "Saint Lawrence River" = saint_lawrence,
  "Oswegatchie River" = remainder("2094493", saint_lawrence)
)

out <- bind_rows(lapply(names(members), \(n)
  data.frame(name = n, seq = seq_along(members[[n]]), id = members[[n]])))

# each flowline belongs to one mainstem; each mainstem is one connected path
stopifnot(!any(duplicated(out$id)))
for (n in names(members)) {
  ids <- members[[n]]
  stopifnot(identical(net$toid[match(ids[-length(ids)], net$id)], ids[-1]))
}

summary <- out |>
  left_join(select(net, id, length_km, ms), by = "id") |>
  group_by(name) |>
  summarise(flowlines = n(), km = round(sum(length_km), 1),
            head = first(id), outlet = last(id),
            v3_3_mainstems = paste(sort(unique(na.omit(ms))), collapse = " "))
print(as.data.frame(summary))

write.csv(out, "data/review/great_lakes_v3_4.csv", row.names = FALSE, quote = FALSE)

# NHDPlusV2 flowlines of the same nine, written to
# data/review/great_lakes_v3_4_nhdpv2.csv. The six v3.3 level paths are split
# where the name changes. Unnamed flowlines go to the Saint Marys on its level
# path (NHDPlusV2 does not name it) and to Tonawanda Creek above the Niagara;
# the unnamed flowlines between the Saint Clair and the Detroit cross Lake
# Saint Clair and belong to no mainstem.
enhd <- arrow::read_parquet(targets::tar_read(enhd_v3),
                            col_select = c("comid", "gnis_name", "hydroseq", "levelpathi"))
# level path, NHDPlusV2 name ("" is unnamed), mainstem (NA is none)
v2_name <- read.csv(text = "levelpathi,gnis_name,name
470172,Waiska River,Waiska River
470172,,Saint Marys River
482215,Black River,Black River
482215,Saint Clair River,Saint Clair River
482215,,
482215,Detroit River,Detroit River
505462,Tonawanda Creek,Tonawanda Creek
505462,,Tonawanda Creek
505462,Niagara River,Niagara River
521625,Oswegatchie River,Oswegatchie River
521625,Saint Lawrence River,Saint Lawrence River
526278,Saint Lawrence River,Saint Lawrence River
505473,Niagara River,Niagara River
505473,Chippawa Channel Niagara River,Niagara River", na.strings = "NA")
v2_name$name[v2_name$name == ""] <- NA

out_v2 <- bind_rows(lapply(unique(v2_name$levelpathi), function(lp) {
  x <- enhd[enhd$levelpathi == lp, ]
  x$gnis_name <- trimws(ifelse(is.na(x$gnis_name), "", x$gnis_name))
  rule <- v2_name[v2_name$levelpathi == lp, ]
  stopifnot(all(x$gnis_name %in% rule$gnis_name))
  data.frame(name = rule$name[match(x$gnis_name, rule$gnis_name)],
             hydroseq = x$hydroseq, comid = x$comid)
})) |>
  filter(!is.na(name)) |>
  arrange(name, desc(hydroseq)) |>
  group_by(name) |>
  mutate(seq = row_number()) |>
  ungroup() |>
  select(name, seq, comid)

stopifnot(setequal(out_v2$name, out$name), !any(duplicated(out_v2$comid)))
print(as.data.frame(summarise(group_by(out_v2, name), flowlines = n(),
                              head = first(comid), outlet = last(comid))))

write.csv(out_v2, "data/review/great_lakes_v3_4_nhdpv2.csv", row.names = FALSE, quote = FALSE)
