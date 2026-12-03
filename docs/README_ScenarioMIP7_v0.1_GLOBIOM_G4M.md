# ScenarioMIP7 v0.1 GLOBIOM/G4M scenario runs: source and reproduction README

Prepared on 2026-12-03 from the user-identified local release workflow.
This branch records the selected code, settings and input snapshots. It is not
a new model run or evidence of numerical reproduction of the historical release.

## Entry point and run settings

- Notebook: [REG59_Trunk5266_MSGfdbkJuly2026_FullSet.Rmd](../REG59_Trunk5266_MSGfdbkJuly2026_FullSet.Rmd).
- Configuration: [custom_REG59_Trunk5266_MSGfdbkJuly2026_full.R](../R/configuration/custom_REG59_Trunk5266_MSGfdbkJuly2026_full.R).
- Run ID: `Trunk5266_MSGfdbkJuly2026FullSet_20260731`.
- GLOBIOM source location: `GLOBIOM_Trunk(5266)/Model/`; scenario entry
  `6_scenarios.gms`; restart `t/a4_r5266.g00`; GAMS version `42.5`.
- REGION59; reporting aggregation `ggi`; scenario IDs `0:41`; `LookupType=3`.
- Preserve the full GAMS arguments and BTC/biodiversity scenario subsets from
  the configuration; do not infer them from the run directory name.
- G4M executable: `G4M_global_REGION37or59_20250612_ImprovDefor_ImprovPriFor.exe`,
  already tracked in the G4M repository. Other local exe variants are not selected.
- `SSP_Population_GDP=1`; preserve the local calibration-adjustment and carbon
  transaction-cost settings. `run_g4m()` copies the REGION59 settings template
  to the generic settings filename before submitting jobs.

## Branch and submodule policy

The pipeline release branch starts from `Branch_Yazhen` commit `b341ab8`.
The annotated pipeline tag `ScenarioMIP7-v0.1` identifies the release snapshot,
including the exact submodule commits. Prefer this fixed tag over the moving
`Branch_ScenarioMIP7` branch when retrieving the v0.1 release.
Use the exact gitlinks in this branch, not the latest remote submodule tips.
The usual clone/submodule commands (when repository access is available) are:

```sh
git clone --branch ScenarioMIP7-v0.1 --recurse-submodules https://github.com/iiasa/GLOBIOM-G4M-link.git
# In an existing, clean release checkout:
git submodule update --init --recursive
```

Do not use `git submodule update --remote` for this release. No `main` branch
was committed, merged into, advanced or pushed during preparation.

- DownScale `BranchYW` retains upstream compatibility changes, with the local
  G4M return values and reference downscale function added.
- DownScale `Branch_ScenarioMIP7` restores the three modified DownScale scripts
  to the exact pre-integration local file hashes. Its principal difference from
  `BranchYW` is `downscaling_GAMSlink_GGL.R`: the R-4.0 library path, original
  REGION37 handling/historical yield fallback, and other original local code
  are retained. The release uses REGION59; the REGION37 fallback is not used
  for the configured release run.
- G4M `Branch_ScenarioMIP7` adds the three local generic historical CSV copies
  on top of the updated `Branch_Yazhen` settings.
- Biodiversity `Branch_YW` includes latest upstream plus the missing-forest-column
  and keyed balance-check fixes. This preserves the pre-integration local script.

## Historical G4M inputs

The generic historical `LandRent`, `SupplyWood` and `Wood_price` CSVs are
byte-identical to the tracked `_REGION59.csv` templates. Their apparent local
modifications are the normal result of selecting REGION59 in `run_g4m()`.
Commit `b244a2b` originally introduced these templates for that purpose.

LandRent and Wood_price contain 59 regional records; SupplyWood contains 58,
with no MaltaReg record. Compared with the default REGION37 files, five EU
aggregates are replaced by country records; the 32 common regions have unchanged
LandRent/Wood_price values. SupplyWood also changes ROWE from
`16.1072564 / 14.43266702 / 12.31969467` to
`24.9512564 / 25.47266702 / 24.19169467` Mm3 for 2000/2010/2020.
These are pre-existing template values. No new interpolation, calibration or
missing-region filling was performed for this snapshot.

## Reproduction prerequisites and boundaries

1. Obtain the complete authorized Trunk5266 working source/input bundle and the
   matching restart, placing them at the configured location. This pipeline Git
   repository does not contain that model tree or its datasets. The fingerprints
   below identify selected local files, not a complete manifest of every model
   dependency or proof that the entire tree is an unmodified SVN revision 5266.
2. Provide GAMS 42.5, the solver/license used for the original runs, the configured
   HTCondor environment, R dependencies, and existing submodule input datasets.
   No dependencies are automatically downloaded by this preparation task.
3. Preserve the DownScale package revision as well as its source script. The
   release script selects the R-4.0 library first; its local `downscalr` package
   is version `0.1.0`, RemoteSha `54a45cf513cb6886e5c620b52f36bb0854d41e00`,
   built with R 4.0.3. The local R-4.2 library and untracked `renv.lock` instead
   describe `0.1.0` at `edc27b976cdd0b8fcff4b96612eccfb069a71e1b` (built with
   R 4.2.3). The package version string alone does not distinguish them.
   The lockfile is therefore not presented as an authoritative release environment.
   Actual historical cluster library resolution still requires run-log evidence.
4. Read the notebook and execute the intended initialization and run stages
   deliberately. Do not execute every chunk blindly: its manual resume section
   contains historical cluster IDs and the literal expression
   `cluster_nr_g4m <- "11287" & "11289"`, which is not an executable assignment
   for two character IDs. Skip that section for a fresh run; use actual returned
   job IDs. This historical text is preserved rather than silently corrected.
5. The optional LUH3 chunks have `eval=FALSE`; their extra component is excluded
   from this release source commit. The final cleanup chunk deletes run files;
   do not execute it when preserving completed results. Plan separate output
   locations before a rerun; the configuration retains the historical run ID.

## Validation performed

- R parsing of the selected pipeline, DownScale and Biodiversity scripts,
  release configuration and notebook R chunks; no chunks were executed.
- DownScale release files compared by SHA256 with pre-integration local copies.
- Three G4M CSV snapshots compared byte-for-byte with REGION59 templates.
- Explicit branch/ref and submodule-pointer checks, followed by remote push checks.
- Existing mixed line endings/trailing whitespace in release copies are retained
  to preserve the local snapshot; they are not numerical validation findings.

No GAMS compilation, solver execution, cluster submission, numerical balance
validation or comparison with the submitted v0.1 result package was performed.
The release is a traceable source/configuration snapshot; a complete independent
reproduction still depends on the external model/input/environment prerequisites.

## Local dependency fingerprints

SHA256 values below identify the files inspected on 2026-12-03. Notebook/config
hashes describe the local source bytes (Git checkout line endings can differ).

| Path | Bytes | SHA256 |
|---|---:|---|
| `GLOBIOM_Trunk(5266)/Model/6_scenarios.gms` | 38600 | `edee3286c754725b612ab3814652c07246bbe227d8e0f755882417ce79137c64` |
| `GLOBIOM_Trunk(5266)/Model/8_merge_output.gms` | 71945 | `954c2153ba0a649f7713b50b56e97f8a50a9cd9c7831b1c50bd1269132a23d35` |
| `GLOBIOM_Trunk(5266)/Model/8_merge_output_tmp.gms` | 71358 | `72029021ef1cd03afd9dc030374cd76de77847822b40a52cda0c1a7f88dc5436` |
| `GLOBIOM_Trunk(5266)/Model/t/a4_r5266.g00` | 338119510 | `f7a57ba474d262955c473960dd2c3938f0a0b3d03aeb2f7187fd6a59f7e2afec` |
| `G4M/G4M_global_REGION37or59_20250612_ImprovDefor_ImprovPriFor.exe` | 1968128 | `986065f8d556cc9150d3dbfa4dc34b01dfdc62ad54860dc2c4029dec3b3f71b4` |
| `DownScale/renv.lock` | 47240 | `e8a35c660edef69071793c4811f3b2189e76cbf09fa49bc6914848ef30af96b1` |
| `REG59_Trunk5266_MSGfdbkJuly2026_FullSet.Rmd` | 8777 | `359c9b9311098c614e5e912d1c756de5470145c2847441ea33b955e0ae2c945d` |
| `R/configuration/custom_REG59_Trunk5266_MSGfdbkJuly2026_full.R` | 6287 | `b269db0e268a31d68ec173ef145f5b46b8ce4411bd1719fc9566c52696250d2b` |
| `DownScale/G4M_link_func.R` | 7554 | `00d64aff27b50d93b0139719bc73296dc8b01f001a6a18dea5318267ec8fb716` |
| `DownScale/downscaling_GAMSlink_GGL.R` | 34555 | `d9468cb88d4dae656db6230fd2e4a2e1625dd3a3b84da00396e4eebf62a8a3ce` |
| `DownScale/downscalr_internal_functions(ref_for_BII_downscaling).R` | 89780 | `32deb8b672ac3a6d67690c4e9b765fd26fe60eaa8a55d32985c08840aa3b111e` |
| `G4M/Data/Default/GLOBIOM2G4M_output_LandRent_beis_08022022_2000_2020.csv` | 4878 | `9726be38ec52b7e79812a4e3b63875a118e6adf2c7a7b269e0e3878fd32b4867` |
| `G4M/Data/Default/GLOBIOM2G4M_output_SupplyWood_beis_08022022_2000_2020.csv` | 5727 | `20fec5fbfa1817f7c7463be2c3b633ea37d6eacb49f661bba987c6590a3cd981` |
| `G4M/Data/Default/GLOBIOM2G4M_output_Wood_price_beis_08022022_2000_2020.csv` | 6264 | `d7bddc74f75771b41b62b39baf2e64596a4d0aee261ce21432f5792346cf3a56` |
| `Biodiversity_Link/get_biodiversity.R` | 59651 | `c8cff8a5548bf9fdecceb83dbab69e39a0e864826be17fc1d0abe3ae5f43276c` |
