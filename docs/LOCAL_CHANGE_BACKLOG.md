# Local changes deferred from the pipeline commits

Inventory date: 2026-12-03. This is a review backlog, not permission to publish
the listed files. Results, logs, caches, installed libraries and original model
datasets are excluded from the source inventory. Local files are retained.

## Scope of the current commits

- Pipeline: run submission, post-processing and root ignore settings.
- DownScale `BranchYW`: retain upstream runtime and REGION37 fixes; add the
  local G4M-link return values and reference `downscale()` implementation.
- G4M `Branch_Yazhen`: use SSP population/GDP inputs by default (`1`) in the
  general, REGION37 and REGION59 settings.
- Biodiversity `Branch_YW`: missing-forest-column handling and keyed
  afforestation balance diagnostics on top of current upstream code.
- Pipeline `Branch_ScenarioMIP7`: pin a separate DownScale release branch with
  the pre-integration local scripts; include the confirmed release notebook,
  its custom configuration and a release reproduction note.

## Future decisions

1. **LUH3:** review and commit extraction, transition, QC, delivery and reporting
   as a separate coherent component. Preserve the existing scientific decision
   boundaries; do not include generated delivery packages in a source commit.
2. **Result review:** review `R/result_check.R`, the CLI and Shiny/report entry
   points, tests and `R/configuration/result_check_example.R` together. The
   uncommitted exception in `R/configuration/.gitignore` belongs with this work.
3. **Explorers, figures and presentations:** review builders and front-end source
   independently of generated HTML, figures, slides and PDFs.
4. **Other scenario notebooks/configurations:** select authoritative versions
   before adding them. Root ignore patterns currently hide many REGION59/MOEJ
   notebooks and custom configurations. Only the confirmed ScenarioMIP7 release
   notebook/configuration are selected for the release branch.
5. **DownScale auxiliary scripts:** review
   `downscalr_internal_functions(check_current_version).R` and
   `export_DS_for_G4M_AfforFormat1.R`; the latter says its function was moved
   into the pipeline helper. Avoid committing duplicate or obsolete helpers.
6. **G4M development assets:** establish which source corresponds to each local
   executable before committing `G4M_global_inREG59/` or additional binaries.
   Exclude `.vs`, compiler products and user-specific project settings.
7. **Biodiversity housekeeping:** `.gitignore` remains a separate local change;
   backup scripts and `Input/config.RData` are not release source changes.
8. **Instructions and continuity:** local `AGENTS.md`, `HANDOVER.md`, `WORKLOG.md`
   and research/review notes need a deliberate sharing review. The requested
   main-branch protection rule is recorded globally and in local instructions.
9. **Backups and other model trees:** retain local backups and model installations;
   do not mass-stage them or treat them as authoritative release source without
   a separate review.

## G4M runtime copies: not independent input amendments

The three unsuffixed historical `LandRent`, `SupplyWood` and `Wood_price` CSVs
under `G4M/Data/Default/` are byte-identical to their already tracked
`_REGION59.csv` templates. `run_g4m()` copies the selected REGION37/59 templates
to these names before execution. At the user's explicit request, they are
committed as input snapshots on G4M `Branch_ScenarioMIP7` only; they are no
longer deferred on that release branch. The generic settings file is likewise populated from the
resolution-specific settings; both templates now carry the requested SSP default.

`LandRent` and `Wood_price` change from 37 to 59 records; `SupplyWood` changes
from 37 to 58 (no `MaltaReg` record). Five EU aggregate regions are replaced by
country records. The wood-supply ROWE values differ between the supplied
REGION37/59 templates. These are existing template differences, not new values
introduced during this Git task; no missing data were filled.

## Deferred source-file inventory

The following inventory covers untracked source/document files under `R/`,
`scripts/`, `reports/`, and `docs/`, plus selected root and ignored scenario
sources. A listed local file is not necessarily ready for publication.

### R (13 files)

- [R/configuration/result_check_example.R](<../R/configuration/result_check_example.R>)
- [R/luh3_delivery_docs.R](<../R/luh3_delivery_docs.R>)
- [R/luh3_extract.R](<../R/luh3_extract.R>)
- [R/luh3_fraction_summary.R](<../R/luh3_fraction_summary.R>)
- [R/luh3_reference_compare.R](<../R/luh3_reference_compare.R>)
- [R/luh3_review_products.R](<../R/luh3_review_products.R>)
- [R/luh3_transitions.R](<../R/luh3_transitions.R>)
- [R/luh3_v1_visuals.R](<../R/luh3_v1_visuals.R>)
- [R/luh3_variable_lookup.R](<../R/luh3_variable_lookup.R>)
- [R/luh3_zenodo_compare.R](<../R/luh3_zenodo_compare.R>)
- [R/result_check.R](<../R/result_check.R>)
- [R/run_submission.R.bak](<../R/run_submission.R.bak>)
- [R/run_submission_bkup_20260111.R](<../R/run_submission_bkup_20260111.R>)

### scripts (56 files)

- [scripts/audit_luh3_documents.py](<../scripts/audit_luh3_documents.py>)
- [scripts/audit_luh3_v1_text.py](<../scripts/audit_luh3_v1_text.py>)
- [scripts/build_luh3_complete_land_fraction.R](<../scripts/build_luh3_complete_land_fraction.R>)
- [scripts/build_luh3_readme_preview.py](<../scripts/build_luh3_readme_preview.py>)
- [scripts/check_globiom_results.R](<../scripts/check_globiom_results.R>)
- [scripts/check_luh3_addtc_stock.R](<../scripts/check_luh3_addtc_stock.R>)
- [scripts/check_luh3_addtc_wide.R](<../scripts/check_luh3_addtc_wide.R>)
- [scripts/check_luh3_c3per_management.R](<../scripts/check_luh3_c3per_management.R>)
- [scripts/check_luh3_c3per_production.R](<../scripts/check_luh3_c3per_production.R>)
- [scripts/check_luh3_c3per_source.R](<../scripts/check_luh3_c3per_source.R>)
- [scripts/check_luh3_formal_v1.R](<../scripts/check_luh3_formal_v1.R>)
- [scripts/check_luh3_html_visuals.py](<../scripts/check_luh3_html_visuals.py>)
- [scripts/check_luh3_management_sources.R](<../scripts/check_luh3_management_sources.R>)
- [scripts/check_luh3_other_natural_source.R](<../scripts/check_luh3_other_natural_source.R>)
- [scripts/check_luh3_transition_landcover.R](<../scripts/check_luh3_transition_landcover.R>)
- [scripts/check_luh3_transition_residuals.R](<../scripts/check_luh3_transition_residuals.R>)
- [scripts/check_luh3_wide_sample.R](<../scripts/check_luh3_wide_sample.R>)
- [scripts/check_luh3_wood_sources.R](<../scripts/check_luh3_wood_sources.R>)
- [scripts/compare_luh3_historical_finalmask.R](<../scripts/compare_luh3_historical_finalmask.R>)
- [scripts/diagnose_luh3_transition_negatives.R](<../scripts/diagnose_luh3_transition_negatives.R>)
- [scripts/diagnose_luh3_transitions.R](<../scripts/diagnose_luh3_transitions.R>)
- [scripts/diagnose_luh3_wood_accounting.R](<../scripts/diagnose_luh3_wood_accounting.R>)
- [scripts/diagnose_luh3_wood_proration.R](<../scripts/diagnose_luh3_wood_proration.R>)
- [scripts/document_luh3_variable_flow.R](<../scripts/document_luh3_variable_flow.R>)
- [scripts/export_luh3_transitions.R](<../scripts/export_luh3_transitions.R>)
- [scripts/extract_magnet_crop_shifters.R](<../scripts/extract_magnet_crop_shifters.R>)
- [scripts/fix_luh3_netcdf_class_metadata.R](<../scripts/fix_luh3_netcdf_class_metadata.R>)
- [scripts/inspect_luh3_historical_netcdf.R](<../scripts/inspect_luh3_historical_netcdf.R>)
- [scripts/install_luh3_transitions.R](<../scripts/install_luh3_transitions.R>)
- [scripts/prepare_luh3_c3per_management.R](<../scripts/prepare_luh3_c3per_management.R>)
- [scripts/prepare_luh3_delivery.R](<../scripts/prepare_luh3_delivery.R>)
- [scripts/prepare_luh3_delivery_v3.R](<../scripts/prepare_luh3_delivery_v3.R>)
- [scripts/prepare_luh3_formal_v1.R](<../scripts/prepare_luh3_formal_v1.R>)
- [scripts/prepare_luh3_transitions.R](<../scripts/prepare_luh3_transitions.R>)
- [scripts/prepare_luh3_wood_accounting.R](<../scripts/prepare_luh3_wood_accounting.R>)
- [scripts/read_luh3_definition_pdf.py](<../scripts/read_luh3_definition_pdf.py>)
- [scripts/rebuild_luh3_netcdf.R](<../scripts/rebuild_luh3_netcdf.R>)
- [scripts/refresh_luh3_fraction_comparison.R](<../scripts/refresh_luh3_fraction_comparison.R>)
- [scripts/relabel_luh3_spatial_csv.py](<../scripts/relabel_luh3_spatial_csv.py>)
- [scripts/relabel_luh3_spatial_v1.R](<../scripts/relabel_luh3_spatial_v1.R>)
- [scripts/relabel_luh3_wide_years.py](<../scripts/relabel_luh3_wide_years.py>)
- [scripts/render_luh3_formal_v1.R](<../scripts/render_luh3_formal_v1.R>)
- [scripts/render_luh3_reports.R](<../scripts/render_luh3_reports.R>)
- [scripts/render_luh3_spatial_v1_figures.R](<../scripts/render_luh3_spatial_v1_figures.R>)
- [scripts/report_luh3_transitions.R](<../scripts/report_luh3_transitions.R>)
- [scripts/review_luh3_formal_v1.R](<../scripts/review_luh3_formal_v1.R>)
- [scripts/revise_luh3_addtc_stock.R](<../scripts/revise_luh3_addtc_stock.R>)
- [scripts/revise_luh3_management.R](<../scripts/revise_luh3_management.R>)
- [scripts/run_luh3_wide_headers.R](<../scripts/run_luh3_wide_headers.R>)
- [scripts/run_luh3_workflow.R](<../scripts/run_luh3_workflow.R>)
- [scripts/summarize_luh3_transition_review.py](<../scripts/summarize_luh3_transition_review.py>)
- [scripts/test_luh3_transitions.R](<../scripts/test_luh3_transitions.R>)
- [scripts/test_result_check.R](<../scripts/test_result_check.R>)
- [scripts/validate_luh3_delivery_v3.R](<../scripts/validate_luh3_delivery_v3.R>)
- [scripts/validate_luh3_fidelity.R](<../scripts/validate_luh3_fidelity.R>)
- [scripts/validate_luh3_netcdf.R](<../scripts/validate_luh3_netcdf.R>)

### reports (37 files)

- [reports/IAMC2026_poster/build_poster_academic_v2.ps1](<../reports/IAMC2026_poster/build_poster_academic_v2.ps1>)
- [reports/IAMC2026_poster/build_poster_options.ps1](<../reports/IAMC2026_poster/build_poster_options.ps1>)
- [reports/IAMC2026_poster/build_poster_synthesis_v3.ps1](<../reports/IAMC2026_poster/build_poster_synthesis_v3.ps1>)
- [reports/IAMC2026_poster/build_poster_userguide_v2.ps1](<../reports/IAMC2026_poster/build_poster_userguide_v2.ps1>)
- [reports/IAMC2026_poster/build_poster_v4.ps1](<../reports/IAMC2026_poster/build_poster_v4.ps1>)
- [reports/IAMC2026_poster/build_poster_v5.ps1](<../reports/IAMC2026_poster/build_poster_v5.ps1>)
- [reports/IAMC2026_poster/export_poster_pdf.ps1](<../reports/IAMC2026_poster/export_poster_pdf.ps1>)
- [reports/IAMC2026_poster/make_poster_figures.R](<../reports/IAMC2026_poster/make_poster_figures.R>)
- [reports/globiom_results_app.R](<../reports/globiom_results_app.R>)
- [reports/lookup_explorer/README.md](<../reports/lookup_explorer/README.md>)
- [reports/lookup_explorer/app/charts.js](<../reports/lookup_explorer/app/charts.js>)
- [reports/lookup_explorer/app/core.js](<../reports/lookup_explorer/app/core.js>)
- [reports/lookup_explorer/app/explorer.css](<../reports/lookup_explorer/app/explorer.css>)
- [reports/lookup_explorer/app/maps.js](<../reports/lookup_explorer/app/maps.js>)
- [reports/lookup_explorer/app/pages.js](<../reports/lookup_explorer/app/pages.js>)
- [reports/lookup_explorer/app/pages2.js](<../reports/lookup_explorer/app/pages2.js>)
- [reports/lookup_explorer/app_v2/charts.js](<../reports/lookup_explorer/app_v2/charts.js>)
- [reports/lookup_explorer/app_v2/core.js](<../reports/lookup_explorer/app_v2/core.js>)
- [reports/lookup_explorer/app_v2/explorer.css](<../reports/lookup_explorer/app_v2/explorer.css>)
- [reports/lookup_explorer/app_v2/maps.js](<../reports/lookup_explorer/app_v2/maps.js>)
- [reports/lookup_explorer/app_v2/pages.js](<../reports/lookup_explorer/app_v2/pages.js>)
- [reports/lookup_explorer/app_v2/pages_maps.js](<../reports/lookup_explorer/app_v2/pages_maps.js>)
- [reports/lookup_explorer/app_v2/pages_series.js](<../reports/lookup_explorer/app_v2/pages_series.js>)
- [reports/lookup_explorer/app_v2/pages_space.js](<../reports/lookup_explorer/app_v2/pages_space.js>)
- [reports/lookup_explorer/app_v3/app.js](<../reports/lookup_explorer/app_v3/app.js>)
- [reports/lookup_explorer/app_v3/data.js](<../reports/lookup_explorer/app_v3/data.js>)
- [reports/lookup_explorer/app_v3/explorer.css](<../reports/lookup_explorer/app_v3/explorer.css>)
- [reports/lookup_explorer/build_explorer_v2.ps1](<../reports/lookup_explorer/build_explorer_v2.ps1>)
- [reports/lookup_explorer/build_explorer_v3.R](<../reports/lookup_explorer/build_explorer_v3.R>)
- [reports/lookup_explorer/build_lookup_explorer.R](<../reports/lookup_explorer/build_lookup_explorer.R>)
- [reports/lookup_explorer/scenario_groups_v3.json](<../reports/lookup_explorer/scenario_groups_v3.json>)
- [reports/lookup_explorer/test_explorer_v3.R](<../reports/lookup_explorer/test_explorer_v3.R>)
- [reports/lookup_explorer/test_explorer_v3.js](<../reports/lookup_explorer/test_explorer_v3.js>)
- [reports/luh3_external_data_overview.Rmd](<../reports/luh3_external_data_overview.Rmd>)
- [reports/luh3_external_v1_overview.Rmd](<../reports/luh3_external_v1_overview.Rmd>)
- [reports/luh3_internal_review_report.Rmd](<../reports/luh3_internal_review_report.Rmd>)
- [reports/luh3_internal_v1_review.Rmd](<../reports/luh3_internal_v1_review.Rmd>)

### docs (38 files)

- [docs/G4M_documentations/Description of G4M output variables for DECC 2016.docx](<../docs/G4M_documentations/Description of G4M output variables for DECC 2016.docx>)
- [docs/G4M_documentations/G4M interface.docx](<../docs/G4M_documentations/G4M interface.docx>)
- [docs/G4M_documentations/G4MOverview_globalVer_2015.pdf](<../docs/G4M_documentations/G4MOverview_globalVer_2015.pdf>)
- [docs/G4M_documentations/G4M_tech_doc_Draft.pdf](<../docs/G4M_documentations/G4M_tech_doc_Draft.pdf>)
- [docs/G4M_documentations/GLOBIOM_Region_59.csv](<../docs/G4M_documentations/GLOBIOM_Region_59.csv>)
- [docs/G4M_documentations/README (1).md](<../docs/G4M_documentations/README (1).md>)
- [docs/G4M_documentations/README_G4M_interfgace.md](<../docs/G4M_documentations/README_G4M_interfgace.md>)
- [docs/G4M_documentations/README_G4M_variables.md](<../docs/G4M_documentations/README_G4M_variables.md>)
- [docs/G4M_documentations/countryregmix.csv](<../docs/G4M_documentations/countryregmix.csv>)
- [docs/GENERAL_AGENT_RULES_TEMPLATE.md](<../docs/GENERAL_AGENT_RULES_TEMPLATE.md>)
- [docs/GLOBIOM_5266_N_REPORTING_STOCKTAKE.md](<../docs/GLOBIOM_5266_N_REPORTING_STOCKTAKE.md>)
- [docs/GLOBIOM_RESULT_REVIEW.md](<../docs/GLOBIOM_RESULT_REVIEW.md>)
- [docs/luh3/CROPLAND_C3PER_REVIEW_20260920.md](<../docs/luh3/CROPLAND_C3PER_REVIEW_20260920.md>)
- [docs/luh3/EXTERNAL_README.md](<../docs/luh3/EXTERNAL_README.md>)
- [docs/luh3/HANDOVER_NEW_CHAT_20260914.md](<../docs/luh3/HANDOVER_NEW_CHAT_20260914.md>)
- [docs/luh3/HANDOVER_NEW_CHAT_20260917.md](<../docs/luh3/HANDOVER_NEW_CHAT_20260917.md>)
- [docs/luh3/INTEGRATED_WORK_PLAN_20260920.md](<../docs/luh3/INTEGRATED_WORK_PLAN_20260920.md>)
- [docs/luh3/INTERNAL_DOCUMENTATION.md](<../docs/luh3/INTERNAL_DOCUMENTATION.md>)
- [docs/luh3/LUH3_EXTRACTION_IMPROVEMENT_PLAN.md](<../docs/luh3/LUH3_EXTRACTION_IMPROVEMENT_PLAN.md>)
- [docs/luh3/LUH3_VARIABLE_MAPPING.md](<../docs/luh3/LUH3_VARIABLE_MAPPING.md>)
- [docs/luh3/PIPELINE_BACKLOG.md](<../docs/luh3/PIPELINE_BACKLOG.md>)
- [docs/luh3/PROMPT_NEW_CHAT_20260917.md](<../docs/luh3/PROMPT_NEW_CHAT_20260917.md>)
- [docs/luh3/PROMPT_NEW_CHAT_20260921.md](<../docs/luh3/PROMPT_NEW_CHAT_20260921.md>)
- [docs/luh3/README_LUH3_DATA_PACKAGE.md](<../docs/luh3/README_LUH3_DATA_PACKAGE.md>)
- [docs/luh3/README_LUH3variables_for_WITCH_V1.md](<../docs/luh3/README_LUH3variables_for_WITCH_V1.md>)
- [docs/luh3/README_full.md](<../docs/luh3/README_full.md>)
- [docs/luh3/REPRODUCE_LUH3_EXTRACTION.md](<../docs/luh3/REPRODUCE_LUH3_EXTRACTION.md>)
- [docs/luh3/SCIENTIFIC_METHODS.md](<../docs/luh3/SCIENTIFIC_METHODS.md>)
- [docs/luh3/SCIENTIFIC_METHODS_INTERNAL.md](<../docs/luh3/SCIENTIFIC_METHODS_INTERNAL.md>)
- [docs/luh3/SPATIAL_TRANSITIONS_WORKPLAN_20260921.md](<../docs/luh3/SPATIAL_TRANSITIONS_WORKPLAN_20260921.md>)
- [docs/luh3/TRANSITIONS_README.md](<../docs/luh3/TRANSITIONS_README.md>)
- [docs/luh3/VARIABLE_EXTRACTION_FLOW_INTERNAL.md](<../docs/luh3/VARIABLE_EXTRACTION_FLOW_INTERNAL.md>)
- [docs/luh3/WITCH_LUH3_EMAIL_DRAFT.md](<../docs/luh3/WITCH_LUH3_EMAIL_DRAFT.md>)
- [docs/luh3/WITCH_LUH3_README_DRAFT.md](<../docs/luh3/WITCH_LUH3_README_DRAFT.md>)
- [docs/luh3/WORKFLOW_EFFICIENCY_REVIEW.md](<../docs/luh3/WORKFLOW_EFFICIENCY_REVIEW.md>)
- [docs/luh3/WORKFLOW_USER_MANUAL.md](<../docs/luh3/WORKFLOW_USER_MANUAL.md>)
- [docs/luh3/handover_luh3extraction.md](<../docs/luh3/handover_luh3extraction.md>)
- [docs/luh3/pixel_area_0p5deg_legacy_template.csv](<../docs/luh3/pixel_area_0p5deg_legacy_template.csv>)

### Root source/notebook/instruction files (including ignored files)

- [0_ScenarioMIP_autoanalyzer_20251102.Rmd](<../0_ScenarioMIP_autoanalyzer_20251102.Rmd>)
- [0_ScenarioMIP_autoanalyzer_20260525.Rmd](<../0_ScenarioMIP_autoanalyzer_20260525.Rmd>)
- [AGENTS.md](<../AGENTS.md>)
- [extract_GLOBIOMG4M_results_LUH3.R](<../extract_GLOBIOMG4M_results_LUH3.R>)
- [fig_1_basic_settings.R](<../fig_1_basic_settings.R>)
- [fig_2_line_plots.R](<../fig_2_line_plots.R>)
- [fig_3_more_IAMCvariables.R](<../fig_3_more_IAMCvariables.R>)
- [fig_4_EMIS_BIOD.R](<../fig_4_EMIS_BIOD.R>)
- [fig_5_SynergyTradeoff_1plus1.R](<../fig_5_SynergyTradeoff_1plus1.R>)
- [fig_6_EnergyFeedback.R](<../fig_6_EnergyFeedback.R>)
- [fig_IAMC2025.R](<../fig_IAMC2025.R>)
- [fig_Lmarkerpaper_20260525.R](<../fig_Lmarkerpaper_20260525.R>)
- [fig_Lmarkerpaper_2_line_20260525.R](<../fig_Lmarkerpaper_2_line_20260525.R>)
- [fig_MarTrans_20260608.R](<../fig_MarTrans_20260608.R>)
- [GLOBIOM-G4M-link_backup_original.Rmd](<../GLOBIOM-G4M-link_backup_original.Rmd>)
- [GLOBIOM-G4M-link_REG59_BetterLookup2SSP1.Rmd](<../GLOBIOM-G4M-link_REG59_BetterLookup2SSP1.Rmd>)
- [GLOBIOM-G4M-link_REG59_BetterLookup2SSP2.Rmd](<../GLOBIOM-G4M-link_REG59_BetterLookup2SSP2.Rmd>)
- [GLOBIOM-G4M-link_REG59_MSGfdbkMay2025.Rmd](<../GLOBIOM-G4M-link_REG59_MSGfdbkMay2025.Rmd>)
- [GLOBIOM-G4M-link_REG59_MSGfdbk_G4M0513.Rmd](<../GLOBIOM-G4M-link_REG59_MSGfdbk_G4M0513.Rmd>)
- [GLOBIOM-G4M-link_REG59_MSGfdbk_NewG4M0.Rmd](<../GLOBIOM-G4M-link_REG59_MSGfdbk_NewG4M0.Rmd>)
- [GLOBIOM-G4M-link_REG59_MSGfdbk_NewG4M1.Rmd](<../GLOBIOM-G4M-link_REG59_MSGfdbk_NewG4M1.Rmd>)
- [GLOBIOM-G4M-link_REG59_MSGfdbk_NewG4M2.Rmd](<../GLOBIOM-G4M-link_REG59_MSGfdbk_NewG4M2.Rmd>)
- [GLOBIOM-G4M-link_REG59_MSGfdbk_NewG4M3.Rmd](<../GLOBIOM-G4M-link_REG59_MSGfdbk_NewG4M3.Rmd>)
- [GLOBIOM-G4M-link_REG59_NewG4Mv20250612.Rmd](<../GLOBIOM-G4M-link_REG59_NewG4Mv20250612.Rmd>)
- [GLOBIOM-G4M-link_REG59_NewG4Mv20250613.Rmd](<../GLOBIOM-G4M-link_REG59_NewG4Mv20250613.Rmd>)
- [GLOBIOM-G4M-link_REG59_NewG4M_20250423.Rmd](<../GLOBIOM-G4M-link_REG59_NewG4M_20250423.Rmd>)
- [GLOBIOM-G4M-link_REG59_TestTrunk5109_20250423.Rmd](<../GLOBIOM-G4M-link_REG59_TestTrunk5109_20250423.Rmd>)
- [HANDOVER.md](<../HANDOVER.md>)
- [MOEJ_Lookup_SSPV2all_noSOC_NBIOD.Rmd](<../MOEJ_Lookup_SSPV2all_noSOC_NBIOD.Rmd>)
- [MOEJ_Lookup_SSPV2all_noSOC_YBIOD.Rmd](<../MOEJ_Lookup_SSPV2all_noSOC_YBIOD.Rmd>)
- [MOEJ_Lookup_SSPV2all_wSOC_NBIOD.Rmd](<../MOEJ_Lookup_SSPV2all_wSOC_NBIOD.Rmd>)
- [MOEJ_Lookup_SSPV2all_wSOC_YBIOD.Rmd](<../MOEJ_Lookup_SSPV2all_wSOC_YBIOD.Rmd>)
- [REG59_BetterLookup2LEDa.Rmd](<../REG59_BetterLookup2LEDa.Rmd>)
- [REG59_BetterLookup2LEDa_New.Rmd](<../REG59_BetterLookup2LEDa_New.Rmd>)
- [REG59_BetterLookup2SSP1a.Rmd](<../REG59_BetterLookup2SSP1a.Rmd>)
- [REG59_BetterLookup2SSP2a.Rmd](<../REG59_BetterLookup2SSP2a.Rmd>)
- [REG59_BetterLookup2SSP2a_New.Rmd](<../REG59_BetterLookup2SSP2a_New.Rmd>)
- [REG59_BetterLookup2SSP3a.Rmd](<../REG59_BetterLookup2SSP3a.Rmd>)
- [REG59_BetterLookup2SSP4a.Rmd](<../REG59_BetterLookup2SSP4a.Rmd>)
- [REG59_BetterLookup2SSP5a.Rmd](<../REG59_BetterLookup2SSP5a.Rmd>)
- [REG59_BetterLookup2SSP5a_New.Rmd](<../REG59_BetterLookup2SSP5a_New.Rmd>)
- [REG59_CIv4.Rmd](<../REG59_CIv4.Rmd>)
- [REG59_forMOEJbranch_MOEJfdbk_Repro.Rmd](<../REG59_forMOEJbranch_MOEJfdbk_Repro.Rmd>)
- [REG59_forMOEJbranch_VeryOldfdbk.Rmd](<../REG59_forMOEJbranch_VeryOldfdbk.Rmd>)
- [REG59_MSGfdbkJune2025.Rmd](<../REG59_MSGfdbkJune2025.Rmd>)
- [REG59_MSGfdbkJune2025corCPrice.Rmd](<../REG59_MSGfdbkJune2025corCPrice.Rmd>)
- [REG59_MSGfdbkJune2025_half30CPrice.Rmd](<../REG59_MSGfdbkJune2025_half30CPrice.Rmd>)
- [REG59_TestMOEJagain_TrunkSSPv2_MOEJfdbk.Rmd](<../REG59_TestMOEJagain_TrunkSSPv2_MOEJfdbk.Rmd>)
- [REG59_TestMOEJagain_TrunkSSPv2_MOEJfdbk_noSOC.Rmd](<../REG59_TestMOEJagain_TrunkSSPv2_MOEJfdbk_noSOC.Rmd>)
- [REG59_TestMOEJagain_TrunkSSPv2_ScenMIPfdbk.Rmd](<../REG59_TestMOEJagain_TrunkSSPv2_ScenMIPfdbk.Rmd>)
- [REG59_TestMOEJagain_Trunk_MOEJfdbk.Rmd](<../REG59_TestMOEJagain_Trunk_MOEJfdbk.Rmd>)
- [REG59_TestMOEJagain_Trunk_MOEJfdbk_noSOC.Rmd](<../REG59_TestMOEJagain_Trunk_MOEJfdbk_noSOC.Rmd>)
- [REG59_TestMOEJagain_Trunk_VeryOldFdbk.Rmd](<../REG59_TestMOEJagain_Trunk_VeryOldFdbk.Rmd>)
- [REG59_TestTrunk5212_MSGfdbkJune2025.Rmd](<../REG59_TestTrunk5212_MSGfdbkJune2025.Rmd>)
- [REG59_TestTrunk5215_MSGfdbkJune2025.Rmd](<../REG59_TestTrunk5215_MSGfdbkJune2025.Rmd>)
- [REG59_TestTrunk5223_MSGfdbkJune2025.Rmd](<../REG59_TestTrunk5223_MSGfdbkJune2025.Rmd>)
- [REG59_TestTrunk5230Nutrient_MSGfdbkJul2025.Rmd](<../REG59_TestTrunk5230Nutrient_MSGfdbkJul2025.Rmd>)
- [REG59_TestTrunk5230_MSGfdbkJul2025.Rmd](<../REG59_TestTrunk5230_MSGfdbkJul2025.Rmd>)
- [REG59_Trunk5264Nutrient_MSGfdbk22Jul2025.Rmd](<../REG59_Trunk5264Nutrient_MSGfdbk22Jul2025.Rmd>)
- [REG59_Trunk5264Nutrient_MSGfdbk22Jul2025_repro.Rmd](<../REG59_Trunk5264Nutrient_MSGfdbk22Jul2025_repro.Rmd>)
- [REG59_Trunk5266_MSGfdbkJuly2026.Rmd](<../REG59_Trunk5266_MSGfdbkJuly2026.Rmd>)
- [REG59_Trunk5266_MSGfdbkJuly2026_forPBLCLIMA.Rmd](<../REG59_Trunk5266_MSGfdbkJuly2026_forPBLCLIMA.Rmd>)
- [REG59_Trunk5266_MSGfdbkJuly2026_FullSetVar.Rmd](<../REG59_Trunk5266_MSGfdbkJuly2026_FullSetVar.Rmd>)
- [REG59_Trunk5266_MSGfdbkJuly2026_Set1_CorrectTrdBiom.Rmd](<../REG59_Trunk5266_MSGfdbkJuly2026_Set1_CorrectTrdBiom.Rmd>)
- [REG59_Trunk5266_MSGfdbkNov2025.Rmd](<../REG59_Trunk5266_MSGfdbkNov2025.Rmd>)
- [REG59_Trunk5266_MSGfdbkNov2025Extra.Rmd](<../REG59_Trunk5266_MSGfdbkNov2025Extra.Rmd>)
- [REG59_Trunk5266_MSGfdbkNov2025Extra2.Rmd](<../REG59_Trunk5266_MSGfdbkNov2025Extra2.Rmd>)
- [REG59_Trunk5266_MSGfdbkOct2025.Rmd](<../REG59_Trunk5266_MSGfdbkOct2025.Rmd>)
- [REG59_Trunk5266_MSGfdbkOct2025_final.Rmd](<../REG59_Trunk5266_MSGfdbkOct2025_final.Rmd>)
- [REG59_Trunk5266_MSGfdbkOct2025_H0Ctax.Rmd](<../REG59_Trunk5266_MSGfdbkOct2025_H0Ctax.Rmd>)
- [REG59_Trunk5266_MSGfdbkOct2025_improvLED.Rmd](<../REG59_Trunk5266_MSGfdbkOct2025_improvLED.Rmd>)
- [REG59_Trunk5266_MSGfdbkOct2025_repro.Rmd](<../REG59_Trunk5266_MSGfdbkOct2025_repro.Rmd>)
- [REG59_Trunk5345_MSGfdbk22Jul2025.Rmd](<../REG59_Trunk5345_MSGfdbk22Jul2025.Rmd>)
- [REG59_TrunkCI5816_GloCCimpact.Rmd](<../REG59_TrunkCI5816_GloCCimpact.Rmd>)
- [REG59_TrunkCI5816_GloCCimpact_netForest.Rmd](<../REG59_TrunkCI5816_GloCCimpact_netForest.Rmd>)
- [reproduce_LUH3_extract_pilot_v2.R](<../reproduce_LUH3_extract_pilot_v2.R>)
- [WORKLOG.md](<../WORKLOG.md>)

### Other ignored configuration sources

- [R/configuration/custom.R](<../R/configuration/custom.R>)
- [R/configuration/custom_BetterLookup2LED.R](<../R/configuration/custom_BetterLookup2LED.R>)
- [R/configuration/custom_BetterLookup2LED_New.R](<../R/configuration/custom_BetterLookup2LED_New.R>)
- [R/configuration/custom_BetterLookup2SSP1a.R](<../R/configuration/custom_BetterLookup2SSP1a.R>)
- [R/configuration/custom_BetterLookup2SSP2.R](<../R/configuration/custom_BetterLookup2SSP2.R>)
- [R/configuration/custom_BetterLookup2SSP2_New.R](<../R/configuration/custom_BetterLookup2SSP2_New.R>)
- [R/configuration/custom_BetterLookup2SSP2a.R](<../R/configuration/custom_BetterLookup2SSP2a.R>)
- [R/configuration/custom_BetterLookup2SSP3a.R](<../R/configuration/custom_BetterLookup2SSP3a.R>)
- [R/configuration/custom_BetterLookup2SSP4a.R](<../R/configuration/custom_BetterLookup2SSP4a.R>)
- [R/configuration/custom_BetterLookup2SSP5a.R](<../R/configuration/custom_BetterLookup2SSP5a.R>)
- [R/configuration/custom_BetterLookup2SSP5a_New.R](<../R/configuration/custom_BetterLookup2SSP5a_New.R>)
- [R/configuration/custom_MOEJ_Lookup_SSPV2all_noSOC_NBIOD.R](<../R/configuration/custom_MOEJ_Lookup_SSPV2all_noSOC_NBIOD.R>)
- [R/configuration/custom_MOEJ_Lookup_SSPV2all_noSOC_YBIOD.R](<../R/configuration/custom_MOEJ_Lookup_SSPV2all_noSOC_YBIOD.R>)
- [R/configuration/custom_MOEJ_Lookup_SSPV2all_wSOC_NBIOD.R](<../R/configuration/custom_MOEJ_Lookup_SSPV2all_wSOC_NBIOD.R>)
- [R/configuration/custom_MOEJ_Lookup_SSPV2all_wSOC_YBIOD.R](<../R/configuration/custom_MOEJ_Lookup_SSPV2all_wSOC_YBIOD.R>)
- [R/configuration/custom_REG59PrepTrunk.R](<../R/configuration/custom_REG59PrepTrunk.R>)
- [R/configuration/custom_REG59PrepTrunk1.R](<../R/configuration/custom_REG59PrepTrunk1.R>)
- [R/configuration/custom_REG59_CIv4.R](<../R/configuration/custom_REG59_CIv4.R>)
- [R/configuration/custom_REG59_MSGfdbkJune2025.R](<../R/configuration/custom_REG59_MSGfdbkJune2025.R>)
- [R/configuration/custom_REG59_MSGfdbkJune2025_half30CPrice.R](<../R/configuration/custom_REG59_MSGfdbkJune2025_half30CPrice.R>)
- [R/configuration/custom_REG59_MSGfdbkJune2025corCPrice.R](<../R/configuration/custom_REG59_MSGfdbkJune2025corCPrice.R>)
- [R/configuration/custom_REG59_MSGfdbkMay2025.R](<../R/configuration/custom_REG59_MSGfdbkMay2025.R>)
- [R/configuration/custom_REG59_MSGfdbk_G4M0513.R](<../R/configuration/custom_REG59_MSGfdbk_G4M0513.R>)
- [R/configuration/custom_REG59_MSGfdbk_NewG4M0.R](<../R/configuration/custom_REG59_MSGfdbk_NewG4M0.R>)
- [R/configuration/custom_REG59_MSGfdbk_NewG4M1.R](<../R/configuration/custom_REG59_MSGfdbk_NewG4M1.R>)
- [R/configuration/custom_REG59_MSGfdbk_NewG4M2.R](<../R/configuration/custom_REG59_MSGfdbk_NewG4M2.R>)
- [R/configuration/custom_REG59_MSGfdbk_newG4M3.R](<../R/configuration/custom_REG59_MSGfdbk_newG4M3.R>)
- [R/configuration/custom_REG59_NewG4M.R](<../R/configuration/custom_REG59_NewG4M.R>)
- [R/configuration/custom_REG59_NewG4M2.R](<../R/configuration/custom_REG59_NewG4M2.R>)
- [R/configuration/custom_REG59_NewG4Mv20250612.R](<../R/configuration/custom_REG59_NewG4Mv20250612.R>)
- [R/configuration/custom_REG59_NewG4Mv20250613.R](<../R/configuration/custom_REG59_NewG4Mv20250613.R>)
- [R/configuration/custom_REG59_SSPRCP_newG4M3.R](<../R/configuration/custom_REG59_SSPRCP_newG4M3.R>)
- [R/configuration/custom_REG59_TestTrunk5109.R](<../R/configuration/custom_REG59_TestTrunk5109.R>)
- [R/configuration/custom_REG59_TestTrunk5212_MSGfdbkJune2025.R](<../R/configuration/custom_REG59_TestTrunk5212_MSGfdbkJune2025.R>)
- [R/configuration/custom_REG59_TestTrunk5215_MSGfdbkJune2025.R](<../R/configuration/custom_REG59_TestTrunk5215_MSGfdbkJune2025.R>)
- [R/configuration/custom_REG59_TestTrunk5223_MSGfdbkJune2025.R](<../R/configuration/custom_REG59_TestTrunk5223_MSGfdbkJune2025.R>)
- [R/configuration/custom_REG59_Trunk5230_MSGfdbk15Jul2025.R](<../R/configuration/custom_REG59_Trunk5230_MSGfdbk15Jul2025.R>)
- [R/configuration/custom_REG59_Trunk5230nutrient_MSGfdbk15Jul2025.R](<../R/configuration/custom_REG59_Trunk5230nutrient_MSGfdbk15Jul2025.R>)
- [R/configuration/custom_REG59_Trunk5264nutrient_MSGfdbk22Jul2025.R](<../R/configuration/custom_REG59_Trunk5264nutrient_MSGfdbk22Jul2025.R>)
- [R/configuration/custom_REG59_Trunk5264nutrient_MSGfdbk22Jul2025_repro.R](<../R/configuration/custom_REG59_Trunk5264nutrient_MSGfdbk22Jul2025_repro.R>)
- [R/configuration/custom_REG59_Trunk5266_MSGfdbkJuly2026_1.R](<../R/configuration/custom_REG59_Trunk5266_MSGfdbkJuly2026_1.R>)
- [R/configuration/custom_REG59_Trunk5266_MSGfdbkJuly2026_1CorrectTrdBiom.R](<../R/configuration/custom_REG59_Trunk5266_MSGfdbkJuly2026_1CorrectTrdBiom.R>)
- [R/configuration/custom_REG59_Trunk5266_MSGfdbkJuly2026_forPBLCLIMAl.R](<../R/configuration/custom_REG59_Trunk5266_MSGfdbkJuly2026_forPBLCLIMAl.R>)
- [R/configuration/custom_REG59_Trunk5266_MSGfdbkJuly2026_full_CorrectTrdBiom.R](<../R/configuration/custom_REG59_Trunk5266_MSGfdbkJuly2026_full_CorrectTrdBiom.R>)
- [R/configuration/custom_REG59_Trunk5266_MSGfdbkNov2025.R](<../R/configuration/custom_REG59_Trunk5266_MSGfdbkNov2025.R>)
- [R/configuration/custom_REG59_Trunk5266_MSGfdbkNov2025Extra.R](<../R/configuration/custom_REG59_Trunk5266_MSGfdbkNov2025Extra.R>)
- [R/configuration/custom_REG59_Trunk5266_MSGfdbkNov2025Extra2.R](<../R/configuration/custom_REG59_Trunk5266_MSGfdbkNov2025Extra2.R>)
- [R/configuration/custom_REG59_Trunk5266_MSGfdbkOct2025.R](<../R/configuration/custom_REG59_Trunk5266_MSGfdbkOct2025.R>)
- [R/configuration/custom_REG59_Trunk5266_MSGfdbkOct2025_H0CTax.R](<../R/configuration/custom_REG59_Trunk5266_MSGfdbkOct2025_H0CTax.R>)
- [R/configuration/custom_REG59_Trunk5266_MSGfdbkOct2025_final.R](<../R/configuration/custom_REG59_Trunk5266_MSGfdbkOct2025_final.R>)
- [R/configuration/custom_REG59_Trunk5266_MSGfdbkOct2025_improvLED.R](<../R/configuration/custom_REG59_Trunk5266_MSGfdbkOct2025_improvLED.R>)
- [R/configuration/custom_REG59_Trunk5266_MSGfdbkOct2025_repro.R](<../R/configuration/custom_REG59_Trunk5266_MSGfdbkOct2025_repro.R>)
- [R/configuration/custom_REG59_Trunk5345_MSGfdbk22Jul2025.R](<../R/configuration/custom_REG59_Trunk5345_MSGfdbk22Jul2025.R>)
- [R/configuration/custom_REG59_TrunkCI5816_GloCCimpact.R](<../R/configuration/custom_REG59_TrunkCI5816_GloCCimpact.R>)
- [R/configuration/custom_REG59_TrunkCI5816_GloCCimpact_netForest.R](<../R/configuration/custom_REG59_TrunkCI5816_GloCCimpact_netForest.R>)
- [R/configuration/custom_REG59_lookup1.R](<../R/configuration/custom_REG59_lookup1.R>)
- [R/configuration/custom_REG59_lookup1ext.R](<../R/configuration/custom_REG59_lookup1ext.R>)
- [R/configuration/custom_REG59_lookup1new.R](<../R/configuration/custom_REG59_lookup1new.R>)
- [R/configuration/custom_REG59test1.R](<../R/configuration/custom_REG59test1.R>)
- [R/configuration/custom_TestMOEJagain.R](<../R/configuration/custom_TestMOEJagain.R>)
- [R/configuration/custom_TestMOEJagain_Trunk5264_MOEJfdbk_noSOC.R](<../R/configuration/custom_TestMOEJagain_Trunk5264_MOEJfdbk_noSOC.R>)
- [R/configuration/custom_TestMOEJagain_Trunk5264_VeryOldFdbk.R](<../R/configuration/custom_TestMOEJagain_Trunk5264_VeryOldFdbk.R>)
- [R/configuration/custom_TestMOEJagain_TrunkSSPV2_MOEJfdbk.R](<../R/configuration/custom_TestMOEJagain_TrunkSSPV2_MOEJfdbk.R>)
- [R/configuration/custom_TestMOEJagain_TrunkSSPV2_MOEJfdbk_noSOC.R](<../R/configuration/custom_TestMOEJagain_TrunkSSPV2_MOEJfdbk_noSOC.R>)
- [R/configuration/custom_TestMOEJagain_TrunkSSPV2_ScenMIPfdbk.R](<../R/configuration/custom_TestMOEJagain_TrunkSSPV2_ScenMIPfdbk.R>)
- [R/configuration/custom_forMOEJbranch_MOEJfdbk_Repro.R](<../R/configuration/custom_forMOEJbranch_MOEJfdbk_Repro.R>)
- [R/configuration/custom_forMOEJbranch_VeryOldfdbk.R](<../R/configuration/custom_forMOEJbranch_VeryOldfdbk.R>)
- [R/configuration/custom_test1.R](<../R/configuration/custom_test1.R>)
