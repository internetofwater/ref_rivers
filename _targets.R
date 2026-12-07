library(targets)

tar_option_set(
  packages = c("dplyr", "sf", "sbtools", "nhdplusTools"),
  format = "rds"
)


if(package_version(packageVersion("nhdplusTools")) < "1.0.1") 
  stop("nhdplusTools version must be greater than 1.0.1")

tar_source()

list(
  tar_target(registry_file, "registry/ref_rivers.csv", format = "file"),
  tar_target(provider_file, "registry/providers.csv", format = "file"),
  tar_target(mainstems_v1, get_mainstems_db_1()),
  tar_target(mainstems_v2, get_mainstems_db_2()),
  tar_target(mainstems_v3, get_mainstems_db_3()),
  tar_target(enhd_v1, get_enhd_1()),
  tar_target(enhd_v2, get_enhd_2()),
  tar_target(enhd_v3, get_enhd_3()),
  tar_target(ref_rivers_v21, get_ref_rivers(
    version = "v2.1", 
    sha256sum = "a9161151f3513206b6d5348c827dca6cbc4df147f8de98847ad1fa1e58a6a099")),
  tar_target(ref_rivers_v30, get_ref_rivers(
    version = "V3",
    sha256sum = "a686d1ee51d29a40f947e89a28ce231e694178291155fe97d5c5bdd57ed23ac9"
  )),
  tar_target(ref_net_v1, get_ref_network_1()),
  tar_target(hr_net, get_hr_lookup()),
  tar_target(nhdp_gdb, hydrogeofetch::download_nhdplusv2("data/nhdp")),
  tar_target(nhdp_geo, sf::read_sf(nhdp_gdb, "NHDFlowline_Network")),
  tar_target(reconciled_mainstems, reconcile_mainstems(mainstems_v2, 
    mainstems_v3,
    enhd_v2,
    enhd_v3, 
    ref_net_v1)),
  tar_target("raw_mainstems", initialize_mainstems(
     enhd_v3,
     ref_rivers_v30,
     ref_net_v1,
     hr_net,
     reconciled_mainstems
  )),
  tar_target(lp_v3_lookup, write_lp_v3_lookup(raw_mainstems, "out/lpv3_lookup.csv",
                                              great_lakes_ids_file), format = "file"),
  tar_target(oconus_ids_file, "registry/oconus_ids.csv", format = "file"),
  tar_target(oconus_membership, get_nhd_3dhp_release("nhd_3dhp_oconus_mainstems"), format = "file"),
  tar_target(oconus_network, get_nhd_3dhp_release("nhd_3dhp_oconus_flownetwork"), format = "file"),
  tar_target(conus_network, get_nhd_3dhp_release("nhd_3dhp_conus_flownetwork"), format = "file"),
  tar_target(oconus_nonnetwork, get_nhd_3dhp_release("nhd_3dhp_nonnetwork_mainstems"), format = "file"),
  tar_target(nhd_final_registry, get_nhd_3dhp_release("nhd_final_registry"), format = "file"),
  tar_target(nhd_hu4, get_nhd_hu4(), format = "file"),
  tar_target(nhd_flowlines, read_nhd_flowlines(nhd_hu4)),
  tar_target(oconus_members, read_oconus_members(oconus_membership, nhd_final_registry)),
  tar_target(oconus_selection, select_oconus_mainstems(nhd_flowlines, oconus_members,
                                                       oconus_network, oconus_nonnetwork)),
  tar_target(oconus_batch, build_oconus_batch(oconus_selection, oconus_members, nhd_flowlines,
                                              oconus_network, nhd_hu4)),
  tar_target(conus_permid_lookup, get_nhd_3dhp_mainstem_lookup(), format = "file"),
  tar_target(oconus_lookup, build_nhd_permid_lookup(oconus_membership, nhd_final_registry, oconus_ids_file)),
  tar_target(oconus_mainstems, make_oconus_mainstems(oconus_batch, oconus_ids_file)),
  tar_target(great_lakes_ids_file, "data/review/great_lakes_v3_4_ids.csv", format = "file"),
  tar_target(great_lakes_members_file, "data/review/great_lakes_v3_4.csv", format = "file"),
  tar_target(great_lakes_members_v2_file, "data/review/great_lakes_v3_4_nhdpv2.csv", format = "file"),
  tar_target(hr_outlets_file, c("data/review/extend_hr_outlets_v3_4.csv",
                                "data/review/extend_hr_outlets_rule_v3_4.csv"), format = "file"),
  tar_target(mainstems, fill_nhd_outlets(extend_hr_heads(extend_hr_outlets(rbind(
    update_great_lakes(make_mainstems(raw_mainstems), ref_net_v1, hr_net,
                       great_lakes_members_file, great_lakes_members_v2_file,
                       great_lakes_ids_file),
    oconus_mainstems), hr_outlets_file), hr_net, great_lakes_ids_file),
    conus_permid_lookup, conus_network)),
  tar_target(mainstem_gpkg, {
    sf::write_sf(linked_mainstems, "out/mainstems.gpkg", "mainstems")
    "out/mainstems.gpkg"
  }, format = "file"),
  tar_target(lookup, write_lookups(mainstems, raw_mainstems, enhd_v3, hr_net,
                                   oconus_lookup, conus_permid_lookup,
                                   great_lakes_members_file, great_lakes_members_v2_file,
                                   great_lakes_ids_file), format = "file"),
  tar_target(validate, validate_mainstems(linked_mainstems)),
  # `lookup` tracks only the NHDPlusV2 file; hash the other two each run
  tar_target(hr_lookup_file, {lookup; "out/nhdphr_lookup.csv"}, format = "file",
             cue = tar_cue(mode = "always")),
  # downstream_mainstem_id and encompassing_mainstem_basins from the reference
  # network and this build's lookups; `mainstems` carries the values as built
  tar_target(headwater_type_file, "data/review/headwater_type_v3_4.csv", format = "file"),
  tar_target(linked_mainstems, add_headwater_type(
    link_mainstems(mainstems, hr_lookup_file, lookup, ref_net_v1),
    enhd_v3, ref_net_v1, oconus_network, headwater_type_file)),
  tar_target(permid_lookup_file, {lookup; "out/nhd_permid_lookup.csv"}, format = "file",
             cue = tar_cue(mode = "always")),
  tar_target(lookup_exceptions_file, "data/review/lookup_exceptions_v3_4.csv", format = "file"),
  tar_target(lookup_check, validate_lookups(mainstems, hr_lookup_file, hr_net,
                                            permid_lookup_file, conus_network,
                                            lookup_exceptions_file)),
  tar_target(non_ref_mainstems, make_nonref(
    mainstems = linked_mainstems, 
    new_net = ref_net_v1, 
    lookup = lookup, 
    out_f = "out/extra_mainstems.gpkg")),
  tar_target(registry, build_registry(linked_mainstems, 
                                      registry = registry_file,
                                      providers = provider_file)),
  tar_target(write_reg, write_registry(registry, registry_file))
)
