#' Preprocess Lurio Landings Data
#'
#' This function preprocesses raw Lurio survey data from Google Cloud Storage.
#' It performs data cleaning, transformation, catch weight calculations using
#' length-weight relationships, and uploads processed data back to GCS.
#'
#' @param log_threshold Logging threshold level (default: logger::DEBUG)
#'
#' @return Invisible NULL. Function processes data and uploads to Google Cloud Storage.
#'
#' @details
#' The function performs the following main operations:
#' 1. Downloads ASFIS species data and Airtable form assets from GCS
#' 2. Downloads raw survey data from GCS as Parquet file
#' 3. Extracts and processes general trip information (dates, location, GPS)
#' 4. Extracts and processes trip details (vessel, gear, fishers, duration)
#' 5. Processes catch data using `process_species_group()` to reshape from wide to long format
#' 6. Calculates catch weights via `calculate_catch_lurio()` using length-weight coefficients
#' 7. Processes market information (catch use and price)
#' 8. Joins all datasets and filters for active surveys
#' 9. Maps survey codes to standardized names using Airtable assets
#' 10. Uploads preprocessed data as versioned Parquet file to GCS
#'
#' @keywords workflow preprocessing
#' @examples
#' \dontrun{
#' preprocess_landings_lurio()
#' }
#' @export
preprocess_landings_lurio <- function(log_threshold = logger::DEBUG) {
  conf <- read_config()

  asfis <- coasts::download_parquet_from_cloud(
    prefix = "asfis",
    provider = conf$storage$google$key,
    options = conf$storage$google$options
  )

  ids_pattern <- form_id_pattern(
    get_airtable_form_id(
      kobo_asset_id = conf$ingestion$`lurio`$asset_id,
      conf = conf
    )
  )

  assets <-
    coasts::cloud_object_name(
      prefix = conf$metadata$airtable$assets,
      provider = conf$storage$google$key,
      version = "latest",
      extension = "rds",
      options = conf$storage$google$options_coasts
    ) |>
    coasts::download_cloud_file(
      provider = conf$storage$google$key,
      options = conf$storage$google$options_coasts
    ) |>
    readr::read_rds() |>
    purrr::keep_at(c("taxa", "gear", "vessels", "sites", "geo")) |>
    purrr::map(
      ~ dplyr::filter(
        .x,
        stringr::str_detect(.data$form_id, .env$ids_pattern)
      )
    ) |>
    purrr::map(
      ~ dplyr::select(
        .x,
        -dplyr::any_of(c("country", "latitude", "longitude"))
      ) |>
        dplyr::distinct()
    )

  # get raw landings from cloud storage
  raw_dat <- coasts::download_parquet_from_cloud(
    prefix = conf$surveys$`lurio`$raw$file_prefix,
    provider = conf$storage$google$key,
    options = conf$storage$google$options
  ) %>%
    dplyr::mutate_all(as.character)

  general_info <-
    raw_dat %>%
    dplyr::rename_with(~ stringr::str_remove(., "group_general/")) %>%
    dplyr::select(
      "submission_id",
      "landing_date",
      enumerator_name = "NOME_DO_AMOSTRADOR",
      "district",
      landing_site_palma = "group_station/district_palma",
      landing_site_mocimboa = "group_station/district_mocimboa",
      "survey_activity",
      "survey_activity_whynot",
      "catch_outcome",
      submission_date = "today",
      gps = "location_coordinates",
    ) %>%
    dplyr::mutate(
      landing_code = dplyr::coalesce(
        .data$landing_site_palma,
        .data$landing_site_mocimboa
      )
    ) %>%
    tidyr::separate(
      .data$gps,
      into = c("lat", "lon", "drop1", "drop2"),
      sep = " "
    ) %>%
    dplyr::relocate("landing_code", .after = "district") %>%
    dplyr::mutate(
      dplyr::across(c("lat", "lon"), as.numeric),
      landing_date = lubridate::as_datetime(.data$landing_date),
      submission_date = lubridate::as_datetime(.data$submission_date),
      district = stringr::str_to_title(.data$district),
      landing_site = dplyr::coalesce(
        .data$landing_site_palma,
        .data$landing_site_mocimboa
      )
    ) %>%
    dplyr::relocate("submission_date", .after = "landing_date") %>%
    dplyr::relocate("landing_site", .after = "district") %>%
    dplyr::select(
      -c(
        "drop1",
        "drop2",
        "landing_code",
        "landing_site_palma",
        "landing_site_mocimboa"
      )
    ) |>
    dplyr::left_join(
      standardize_enumerator_names(
        data = raw_dat,
        max_distance = 2
      ),
      by = "submission_id"
    ) |>
    dplyr::relocate(
      "enumerator_name_clean",
      .after = "submission_id"
    ) |>
    dplyr::select(-"enumerator_name")

  trip_info <-
    raw_dat %>%
    dplyr::rename_with(~ stringr::str_remove(., "group_trip/")) %>%
    dplyr::select(
      "submission_id",
      "has_boat",
      "boat_reg_no",
      "has_PDS",
      tracker_imei = "PDS_IMEI",
      "vessel_type",
      "propulsion_gear",
      "trip_duration",
      "habitat",
      male_fishers = "no_fishers/no_men_fishers",
      female_fishers = "no_fishers/no_women_fishers",
      child_fishers = "no_fishers/no_child_fishers",
      gear = "gear_type",
      "mesh_size",
      "hook_size",
      "hook_size_other"
    ) %>%
    dplyr::mutate(
      dplyr::across(
        dplyr::ends_with("fishers"),
        ~ stringr::str_remove(.x, "_")
      ), # Remove the suffix but need to be fixed
      dplyr::across(
        c(
          "trip_duration",
          "mesh_size",
          "hook_size",
          "hook_size_other",
          dplyr::ends_with("fishers")
        ),
        as.numeric
      ),
      n_fishers = rowSums(
        dplyr::across(dplyr::ends_with("fishers")),
        na.rm = TRUE
      ),
      # propulsion_gear = dplyr::case_when(
      #  .data$propulsion_gear == "1" ~ "Engine",
      #  .data$propulsion_gear == "2" ~ "Sail",
      #  .data$propulsion_gear == "3" ~ "Oar",
      #  TRUE ~ NA_character_
      # ),
      hook_size = dplyr::coalesce(.data$hook_size, .data$hook_size_other)
    ) %>%
    dplyr::select(
      -c(
        "hook_size_other",
        "male_fishers",
        "female_fishers",
        "child_fishers"
      )
    )

  catch_info <-
    raw_dat %>%
    process_species_group() %>% # Use the duckdb version for faster processing
    dplyr::bind_rows() %>%
    dplyr::mutate(
      length_class = dplyr::case_when(
        length_class == "5_10" ~ 7.5,
        length_class == "10_15" ~ 12.5,
        length_class == "15_20" ~ 17.5,
        length_class == "20_25" ~ 22.5,
        length_class == "25_30" ~ 27.5,
        length_class == "30_35" ~ 32.5,
        length_class == "35_40" ~ 37.5,
        length_class == "40_45" ~ 42.5,
        length_class == "45_50" ~ 47.5,
        length_class == "50_55" ~ 52.5,
        length_class == "55_60" ~ 57.5,
        TRUE ~ as.numeric(length_class)
      )
    ) %>%
    dplyr::mutate(dplyr::across(
      c("value", "n_buckets", "weight_bucket", "catch_estimate"),
      as.numeric
    )) %>%
    dplyr::rename(
      catch_number = "selected_species",
      counts = "value"
    ) %>%
    dplyr::left_join(
      assets$taxa,
      by = c("catch_number" = "survey_label")
    ) %>%
    dplyr::select(
      "submission_id",
      n_catch = "n",
      count_method = "collection_type",
      survey_label = "catch_number",
      catch_taxon = "alpha3_code",
      "scientific_name",
      "catch_estimate",
      "n_buckets",
      "weight_bucket",
      individuals = "counts",
      length = "length_class"
    ) |>
    # Retired codes stay in historical submissions -- editing a Kobo form does
    # not rewrite data already collected. Remap them on read.
    dplyr::mutate(
      catch_taxon = dplyr::case_when(
        .data$catch_taxon == "TUN" ~ "TUS",
        .data$catch_taxon == "SKH" ~ "CVX",
        .data$catch_taxon == "CLP" ~ "ANX",
        TRUE ~ .data$catch_taxon
      )
    )

  # Releases are pinned in config. Left at "latest", a container rebuild can
  # silently change published catch.
  lwcoeffs <- getLWCoeffs(
    taxa_list = unique(catch_info$catch_taxon),
    asfis_list = asfis,
    fb_version = conf$metadata$fishbase$fishbase_version %||% "latest",
    slb_version = conf$metadata$fishbase$sealifebase_version %||% "latest",
    fao_areas = conf$metadata$fishbase$fao_areas %||% 51,
    inland_fao_areas = conf$metadata$fishbase$inland_fao_areas,
    taxa_lengths = coasts::download_parquet_from_cloud(
      prefix = conf$metadata$fishbase$taxa_enriched$file_prefix,
      provider = conf$storage$google$key,
      options = conf$storage$google$options_coasts
    )
  )

  # FLY now also resolves from FishBase, so replace rather than append -- two
  # rows would duplicate the join key. The manual value stays authoritative,
  # since the two disagree by roughly 2.5x and switching needs its own review.
  fly_lwcoeffs <- dplyr::tibble(
    catch_taxon = "FLY",
    n = 0,
    lw_a = 0.00631,
    lw_b = 3.05
  )
  lwcoeffs$lw <- lwcoeffs$lw |>
    dplyr::filter(.data$catch_taxon != "FLY") |>
    dplyr::bind_rows(fly_lwcoeffs)

  # Assert after the manual coefficients are pooled in, so FLY counts as covered
  assert_taxa_coverage(
    taxa_list = unique(catch_info$catch_taxon),
    lw = lwcoeffs$lw
  )

  catch_df <-
    calculate_catch_lurio(catch_data = catch_info, lwcoeffs = lwcoeffs$lw) |>
    dplyr::left_join(lwcoeffs$ml, by = "catch_taxon")

  market_info <-
    raw_dat %>%
    dplyr::rename_with(
      ~ stringr::str_remove(., "group_conservation_trading/")
    ) %>%
    dplyr::select(
      "submission_id",
      "catch_use",
      "catch_price",
      "total_catch_value"
    ) %>%
    dplyr::mutate(
      catch_price = dplyr::coalesce(.data$catch_price, .data$total_catch_value)
    ) %>%
    dplyr::select(-"total_catch_value") %>%
    dplyr::mutate(catch_price = as.numeric(.data$catch_price))

  info_list <- list(general_info, trip_info, catch_df, market_info)

  preprocessed_landings <-
    purrr::reduce(
      info_list,
      dplyr::full_join,
      by = "submission_id"
    ) |>
    #dplyr::filter(.data$survey_activity == "1") |>
    dplyr::select(
      -c("survey_activity_whynot", "tracker_imei")
    ) |>
    dplyr::rename(survey_label = "catch_taxon", catch_taxon = "survey_label")

  preprocessed_data <-
    map_surveys(
      data = preprocessed_landings,
      taxa_mapping = assets$taxa,
      gear_mapping = assets$gear,
      vessels_mapping = assets$vessels,
      sites_mapping = assets$sites,
      geo_mapping = assets$geo
    ) |>
    dplyr::mutate(
      habitat = dplyr::case_when(
        .data$habitat == "1" ~ "Reef",
        .data$habitat == "2" ~ "FAD",
        .data$habitat == "3" ~ "Open sea",
        .data$habitat == "4" ~ "Shore",
        .data$habitat == "6" ~ "Mangrove",
        .data$habitat == "7" ~ "Seagrass",
        TRUE ~ .data$habitat
      )
    ) |>
    dplyr::select(-c("survey_label", "airtable_id"))

  logger::log_info("Uploading preprocessed data to cloud storage")
  # upload preprocessed landings
  coasts::upload_parquet_to_cloud(
    data = preprocessed_data,
    prefix = conf$surveys$`lurio`$preprocessed$file_prefix,
    provider = conf$storage$google$key,
    options = conf$storage$google$options
  )

  invisible(NULL)
}

#' Preprocess ADNAP Landings Data
#'
#' This function preprocesses raw ADNAP survey data from Google Cloud Storage.
#' It performs data cleaning, transformation, catch weight calculations using
#' length-weight relationships, and uploads processed data back to GCS.
#'
#' @param log_threshold Logging threshold level (default: logger::DEBUG)
#'
#' @return Invisible NULL. Function processes data and uploads to Google Cloud Storage.
#'
#' @details
#' The function performs the following main operations:
#' 1. Downloads ASFIS species data and Airtable form assets from GCS
#' 2. Downloads raw survey data from GCS as Parquet file
#' 3. Processes general trip information using `preprocess_general_adnap()`
#' 4. Processes catch data using `preprocess_catch()` which handles survey version detection
#' 5. Calculates catch weights via `calculate_catch_adnap()` using length-weight coefficients
#' 6. Joins trip and catch data
#' 7. Maps survey codes to standardized names using Airtable assets
#' 8. Uploads preprocessed data as versioned Parquet file to GCS
#'
#' @keywords workflow preprocessing
#' @examples
#' \dontrun{
#' preprocess_landings_adnap()
#' }
#' @export
preprocess_landings_adnap <- function(log_threshold = logger::DEBUG) {
  conf <- read_config()

  asfis <- coasts::download_parquet_from_cloud(
    prefix = "asfis",
    provider = conf$storage$google$key,
    options = conf$storage$google$options
  )

  ids_pattern <- form_id_pattern(
    get_airtable_form_id(
      kobo_asset_id = conf$ingestion$`adnap`$asset_id,
      conf = conf
    )
  )

  assets <-
    coasts::cloud_object_name(
      prefix = conf$metadata$airtable$assets,
      provider = conf$storage$google$key,
      version = "latest",
      extension = "rds",
      options = conf$storage$google$options_coasts
    ) |>
    coasts::download_cloud_file(
      provider = conf$storage$google$key,
      options = conf$storage$google$options_coasts
    ) |>
    readr::read_rds() |>
    purrr::keep_at(c("taxa", "gear", "vessels", "sites", "geo")) |>
    purrr::map(
      ~ dplyr::filter(
        .x,
        stringr::str_detect(.data$form_id, .env$ids_pattern)
      )
    ) |>
    purrr::map(
      ~ dplyr::select(
        .x,
        -dplyr::any_of(c("country", "latitude", "longitude"))
      ) |>
        dplyr::distinct()
    )

  # get raw landings from cloud storage
  raw_dat <- coasts::download_parquet_from_cloud(
    prefix = conf$surveys$`adnap`$raw$file_prefix,
    provider = conf$storage$google$key,
    options = conf$storage$google$options
  ) %>%
    dplyr::mutate_all(as.character)

  trip_info <- preprocess_general_adnap(data = raw_dat)
  catch_info <- preprocess_catch(data = raw_dat)
  catch_df <- process_version_data(
    catch_info = catch_info,
    asfis = asfis,
    conf = conf
  )

  preprocessed_landings <-
    dplyr::left_join(trip_info, catch_df, by = "submission_id") |>
    dplyr::arrange(.data$submission_id, .data$n_catch) |>
    dplyr::distinct()

  # KoBo choice list `dx7qi97` behind `group_trip/habitat`. The list was
  # renamed and extended part-way through the form's life: versions
  # vWMxUBnadxLX3ashwjxLKj and vD3vqVYfJGPqEoxLKn4FbR code the same six
  # options numerically ("3" is `deep sea / mar profundo`, the option later
  # renamed `opsea`), so both codings have to resolve.
  habitat_names <- c(
    creef = "Reef",
    fad = "FAD",
    opsea = "Open sea",
    shore = "Shore",
    mang = "Mangrove",
    seagr = "Seagrass",
    east = "Estuary",
    intzone = "Intertidal zone",
    rock = "Rocky area / Reef base",
    mud = "Mud / Algae / Sand",
    `1` = "Reef",
    `2` = "FAD",
    `3` = "Open sea",
    `4` = "Shore",
    `6` = "Mangrove",
    `7` = "Seagrass"
  )

  preprocessed_data <-
    map_surveys(
      data = preprocessed_landings,
      taxa_mapping = assets$taxa,
      gear_mapping = assets$gear,
      vessels_mapping = assets$vessels,
      sites_mapping = assets$sites,
      geo_mapping = assets$geo
    )

  # An unmapped code used to fall through this mapping unchanged and reach the
  # API as a bare form value, sitting in a column of habitat names. Stop on it
  # instead: a new or renamed choice is a form change to mirror here, not
  # something to publish.
  unmapped_habitat <- setdiff(
    unique(stats::na.omit(preprocessed_data$habitat)),
    names(habitat_names)
  )

  if (length(unmapped_habitat) > 0) {
    stop(
      "Unmapped habitat code(s) in the ADNAP form: ",
      paste(sort(unmapped_habitat), collapse = ", "),
      ". These are raw values of `group_trip/habitat` with no entry in ",
      "`habitat_names`, and passing them through publishes a bare code in a ",
      "column of habitat names. Read the choice list off the form version ",
      "that carries them (KoBo `/api/v2/assets/{asset}/versions/{version}/`, ",
      "list `dx7qi97`) and add the mapping.",
      call. = FALSE
    )
  }

  preprocessed_data <-
    preprocessed_data |>
    dplyr::mutate(habitat = unname(habitat_names[.data$habitat])) |>
    dplyr::distinct() |>
    dplyr::select(-"airtable_id")

  logger::log_info("Uploading preprocessed data to cloud storage")
  # upload preprocessed landings
  coasts::upload_parquet_to_cloud(
    data = preprocessed_data,
    prefix = conf$surveys$`adnap`$preprocessed$file_prefix,
    provider = conf$storage$google$key,
    options = conf$storage$google$options
  )

  invisible(NULL)
}


#' Process Species Length and Catch Data
#'
#' @description
#' Processes raw survey data to extract and organize species information, length measurements,
#' and catch estimates. Handles both empty and non-empty submissions, converting wide-format
#' survey data into a structured list of tibbles.
#'
#' @param data A data frame containing raw survey data with required columns:
#'   * submission_id: Unique identifier for each submission
#'   * group_species_*: Species information columns
#'   * Optional: no_individuals_*, fish_length_over*, catch_estimate columns
#'
#' @return A list of tibbles, one per submission_id, containing:
#'   * Basic information: submission_id, species data, catch estimates
#'   * Length data: When available, includes length classes and measurements
#'   * Empty submissions: Preserved with NA values
#'
#' @keywords preprocessing
#'
#' @examples
#' \dontrun{
#' results <- process_species_group(raw_dat)
#' submission_data <- results[["1234"]]
#' }
#'
#' @export
process_species_group <- function(data = NULL) {
  # ----------------------------
  # Step 1: Identify fully empty submissions
  # ----------------------------
  group_species_cols <- grep("^group_species", names(data), value = TRUE)
  group_species_data <- data[, c("submission_id", group_species_cols)]

  # Find empty submissions (all group_species columns are NA)
  empty_submissions <- group_species_data[
    apply(group_species_data[, group_species_cols], 1, function(x) {
      all(is.na(x))
    }),
  ]

  # Create empty dataframe template
  empty_df <- data.frame(
    submission_id = empty_submissions$submission_id,
    n = NA_character_,
    selected_species = NA_character_,
    length_class = NA_character_,
    value = NA_character_,
    collection_type = NA_character_,
    n_buckets = NA_character_,
    weight_bucket = NA_character_,
    catch_estimate = NA_character_,
    stringsAsFactors = FALSE
  )

  # Filter out empty submissions from main data
  non_empty_data <- group_species_data[
    !group_species_data$submission_id %in% empty_submissions$submission_id,
  ]

  if (nrow(non_empty_data) == 0) {
    return(split(empty_df, as.character(empty_df$submission_id)))
  }

  # ----------------------------
  # Step 2: Process and reshape the data for non-empty submissions
  # ----------------------------
  # Convert everything to character
  non_empty_data[] <- lapply(non_empty_data, as.character)

  # Reshape from wide to long
  processed_data <- tidyr::pivot_longer(
    non_empty_data,
    cols = -"submission_id",
    names_to = c("dummy", "n", "var"),
    names_sep = "/"
  ) %>%
    dplyr::mutate(
      var = ifelse(is.na(.data$var), .data$n, .data$var),
      n = stringr::str_extract(.data$dummy, "\\d+")
    ) %>%
    tidyr::pivot_wider(names_from = "var", values_from = "value") %>%
    dplyr::mutate(
      selected_species = dplyr::coalesce(
        .data$group_species_001,
        .data$selected_species
      )
    ) %>%
    dplyr::filter(!is.na(.data$selected_species)) %>%
    dplyr::select(-"group_species_001", -"dummy")

  # ----------------------------
  # Step 3: Process length class data for non-empty submissions
  # ----------------------------
  no_individuals_cols <- grep(
    "^no_individuals",
    names(processed_data),
    value = TRUE
  )
  over_length_cols <- grep(
    "^fish_length_over",
    names(processed_data),
    value = TRUE
  )

  length_data <- processed_data %>%
    dplyr::select(
      "submission_id",
      "n",
      "selected_species",
      tidyselect::all_of(c(no_individuals_cols, over_length_cols))
    ) %>%
    tidyr::pivot_longer(
      cols = tidyselect::all_of(no_individuals_cols),
      names_to = "length_class",
      values_to = "value"
    ) %>%
    dplyr::filter(!is.na(.data$value), !.data$value == "0") %>%
    dplyr::mutate(
      length_class = stringr::str_replace(
        .data$length_class,
        "^no_individuals_",
        ""
      ),
      length_class = tolower(stringr::str_trim(.data$length_class)),
      length_class = dplyr::case_when(
        !is.na(.data$fish_length_over60) & .data$length_class == "over60" ~
          .data$fish_length_over60,
        !is.na(.data$fish_length_over35) & .data$length_class == "over35" ~
          .data$fish_length_over35,
        TRUE ~ .data$length_class
      )
    ) %>%
    dplyr::select(-tidyselect::all_of(over_length_cols)) |>
    dplyr::filter(!.data$length_class == "0")

  # ----------------------------
  # Step 4: Get bucket-related data and other variables for non-empty submissions
  # ----------------------------
  buckets_data <- processed_data %>%
    dplyr::select(
      "submission_id",
      "n",
      "collection_type",
      "selected_species",
      "n_buckets",
      "weight_bucket",
      "catch_estimate"
    )

  # ----------------------------
  # Step 5 & 6: Merge all data
  # ----------------------------
  final_output <- dplyr::full_join(
    length_data,
    buckets_data,
    by = c("submission_id", "n", "selected_species")
  ) %>%
    dplyr::bind_rows(empty_df)

  # Split by submission_id and return
  return(split(final_output, as.character(final_output$submission_id)))
}

#' Calculate Catch Weight from Length-Weight Relationships or Bucket Measurements
#'
#' @description
#' Calculates total catch weight using either length-weight relationships or bucket measurements.
#' The function prioritizes length-based calculations when available, falling back to bucket-based
#' measurements when length data is missing. For octopus (`OCZ` and `OQC`), the
#' function converts the recorded arm-span to mantle length by dividing by 5.5
#' before applying the length-weight formula, because the published
#' coefficients for both are fitted on mantle length.
#'
#' @param catch_data A data frame containing catch information with columns:
#'   \itemize{
#'     \item submission_id - Unique identifier for the catch
#'     \item n_catch - Number of catch events
#'     \item catch_taxon - FAO 3-alpha code
#'     \item individuals - Number of individuals (for length-based calculations)
#'     \item length - Length measurement in cm
#'     \item n_buckets - Number of buckets
#'     \item weight_bucket - Weight per bucket in kg
#'   }
#' @param lwcoeffs A data frame containing length-weight coefficients with columns:
#'   \itemize{
#'     \item catch_taxon - FAO 3-alpha code
#'     \item lw_a - geometric mean of parameter 'a' across studies
#'     \item lw_b - arithmetic mean of parameter 'b' across studies
#'   }
#'
#' @return A tibble with the following columns:
#'   \itemize{
#'     \item submission_id - Unique identifier for the catch
#'     \item n_catch - Number of catch events
#'     \item catch_taxon - FAO 3-alpha code
#'     \item individuals - Number of individuals
#'     \item length - Length measurement in cm
#'     \item n_buckets - Number of buckets
#'     \item weight_bucket - Weight per bucket in kg
#'     \item catch_kg - Total catch weight in kg
#'   }
#'
#' @details
#' The function calculates catch weight using two methods:
#' 1. Length-based calculation: W = a * L^b * N / 1000
#'    Where:
#'    - W is total weight in kg
#'    - a and b are length-weight relationship coefficients aggregated across
#'      studies (geometric mean of a, arithmetic mean of b; cf. Froese 2006)
#'    - L is length in cm
#'    - N is number of individuals
#'
#' 2. Bucket-based calculation: W = n_buckets * weight_bucket
#'    Where:
#'    - W is total weight in kg
#'    - n_buckets is number of buckets
#'    - weight_bucket is weight per bucket in kg
#'
#' The final catch_kg uses length-based calculation when available,
#' falling back to bucket-based calculation when length data is missing.
#'
#' @examples
#' \dontrun{
#' # Calculate catch weights
#' catch_weights <- calculate_catch_lurio(
#'   catch_data = catch_data,
#'   lwcoeffs = length_weight_coeffs
#' )
#' }
#'
#' @note
#' - Length-based calculations aggregate study-level (a, b) pairs as
#'   a = exp(mean(log(a))) (geometric mean), b = mean(b) (arithmetic mean).
#'   This preserves the log-linear nature of the length-weight relationship.
#' - All weights are returned in kilograms
#' - NA values are returned when neither calculation method is possible
#'
#' @keywords mining preprocessing
#' @export
calculate_catch_lurio <- function(catch_data = NULL, lwcoeffs = NULL) {
  catch_data |>
    dplyr::left_join(lwcoeffs, by = "catch_taxon") |>
    dplyr::mutate(
      # Calculate weight in grams for records with length measurements
      catch_length_gr = dplyr::case_when(
        # Octopus coefficients are fitted on mantle length, but surveys record
        # arm-span. Both octopus codes need the conversion.
        !is.na(.data$length) &
          !is.na(.data$lw_a) &
          !is.na(.data$lw_b) &
          .data$catch_taxon %in% c("OCZ", "OQC") ~
          .data$lw_a * ((.data$length / 5.5)^.data$lw_b),
        # General case for other species - direct calculation
        !is.na(.data$length) & !is.na(.data$lw_a) & !is.na(.data$lw_b) ~
          .data$lw_a * (.data$length^.data$lw_b),
        # Otherwise NA
        TRUE ~ NA_real_
      ),
      # Convert to kilograms
      catch_length_kg = (.data$catch_length_gr * .data$individuals) / 1000,
      # Calculate weight from bucket information if available
      catch_bucket_kg = dplyr::case_when(
        !is.na(.data$n_buckets) & !is.na(.data$weight_bucket) ~
          .data$n_buckets * .data$weight_bucket,
        # Otherwise NA
        TRUE ~ NA_real_
      )
    ) |>
    dplyr::mutate(
      catch_kg = dplyr::coalesce(.data$catch_length_kg, .data$catch_bucket_kg)
    ) |>
    dplyr::select(
      "submission_id",
      "n_catch",
      "survey_label",
      "catch_taxon",
      "individuals",
      "length",
      "n_buckets",
      "weight_bucket",
      "catch_kg",
      "catch_estimate"
    )
}


#' Calculate Fishery Metrics
#'
#' Transforms catch-level data into normalized fishery performance indicators.
#' Calculates site-level, gear-specific, and species-specific metrics.
#'
#' @param data A data frame with catch records containing required columns:
#'   submission_id, landing_date, district, gear, catch_outcome, no_men_fishers,
#'   no_women_fishers, no_child_fishers, catch_taxon, catch_price, catch_kg
#'
#' @return A data frame in normalized long format with columns: landing_site,
#'   year_month, metric_type, metric_value, gear_type, species, rank
#'
#' @keywords preprocessing
#' @export
calculate_fishery_metrics <- function(data = NULL) {
  catch_data <- data |>
    dplyr::filter(.data$catch_outcome == "1") |>
    dplyr::select(
      "submission_id",
      "landing_date",
      "district",
      "gear",
      "trip_duration",
      n_fishers = "tot_fishers",
      "catch_taxon",
      "catch_price",
      "catch_kg"
    ) |>
    dplyr::mutate(
      year_month = lubridate::floor_date(.data$landing_date, "month")
    ) |>
    dplyr::rename(
      landing_site = "district",
      species = "catch_taxon"
    )

  trip_level_data <- catch_data |>
    dplyr::group_by(
      .data$submission_id,
      .data$landing_date,
      .data$landing_site,
      .data$gear,
      .data$n_fishers,
      .data$year_month
    ) |>
    dplyr::summarise(
      trip_total_catch_kg = sum(.data$catch_kg, na.rm = TRUE),
      trip_total_revenue = sum(.data$catch_price, na.rm = TRUE),
      .groups = "drop"
    )

  site_level_metrics <- trip_level_data |>
    dplyr::group_by(.data$landing_site, .data$year_month) |>
    dplyr::summarise(
      avg_fishers_per_trip = mean(.data$n_fishers, na.rm = TRUE),
      avg_catch_per_trip = mean(.data$trip_total_catch_kg, na.rm = TRUE),
      .groups = "drop"
    ) |>
    tidyr::pivot_longer(
      cols = c("avg_fishers_per_trip", "avg_catch_per_trip"),
      names_to = "metric_type",
      values_to = "metric_value"
    ) |>
    dplyr::mutate(
      gear_type = NA_character_,
      species = NA_character_,
      rank = NA_integer_
    )

  gear_metrics <- trip_level_data |>
    dplyr::group_by(.data$landing_site, .data$year_month) |>
    dplyr::mutate(total_trips = dplyr::n()) |>
    dplyr::add_count(.data$gear, name = "gear_count") |>
    dplyr::slice_max(.data$gear_count, n = 1, with_ties = FALSE) |>
    dplyr::distinct(.data$landing_site, .data$year_month, .keep_all = TRUE) |>
    dplyr::mutate(
      pct_main_gear = (.data$gear_count / .data$total_trips) * 100
    ) |>
    dplyr::select(
      "landing_site",
      "year_month",
      "gear",
      "pct_main_gear"
    ) |>
    dplyr::ungroup()

  predominant_gear_metrics <- gear_metrics |>
    dplyr::transmute(
      landing_site = .data$landing_site,
      year_month = .data$year_month,
      metric_type = "predominant_gear",
      metric_value = NA_real_,
      gear_type = .data$gear,
      species = NA_character_,
      rank = NA_integer_
    )

  pct_main_gear_metrics <- gear_metrics |>
    dplyr::transmute(
      landing_site = .data$landing_site,
      year_month = .data$year_month,
      metric_type = "pct_main_gear",
      metric_value = .data$pct_main_gear,
      gear_type = NA_character_,
      species = NA_character_,
      rank = NA_integer_
    )

  cpue_metrics <- trip_level_data |>
    dplyr::mutate(cpue = .data$trip_total_catch_kg / .data$n_fishers) |>
    dplyr::group_by(.data$landing_site, .data$year_month, .data$gear) |>
    dplyr::summarise(
      avg_cpue = mean(.data$cpue, na.rm = TRUE),
      .groups = "drop"
    ) |>
    dplyr::transmute(
      landing_site = .data$landing_site,
      year_month = .data$year_month,
      metric_type = "cpue",
      metric_value = .data$avg_cpue,
      gear_type = .data$gear,
      species = NA_character_,
      rank = NA_integer_
    )

  rpue_metrics <- trip_level_data |>
    dplyr::mutate(rpue = .data$trip_total_revenue / .data$n_fishers) |>
    dplyr::group_by(.data$landing_site, .data$year_month, .data$gear) |>
    dplyr::summarise(
      avg_rpue = mean(.data$rpue, na.rm = TRUE),
      .groups = "drop"
    ) |>
    dplyr::transmute(
      landing_site = .data$landing_site,
      year_month = .data$year_month,
      metric_type = "rpue",
      metric_value = .data$avg_rpue,
      gear_type = .data$gear,
      species = NA_character_,
      rank = NA_integer_
    )

  species_metrics <- catch_data |>
    dplyr::group_by(.data$landing_site, .data$year_month, .data$species) |>
    dplyr::summarise(
      total_species_catch = sum(.data$catch_kg, na.rm = TRUE),
      .groups = "drop"
    ) |>
    dplyr::group_by(.data$landing_site, .data$year_month) |>
    dplyr::mutate(
      total_site_catch = sum(.data$total_species_catch),
      species_pct = (.data$total_species_catch / .data$total_site_catch) * 100
    ) |>
    dplyr::arrange(
      .data$landing_site,
      .data$year_month,
      dplyr::desc(.data$species_pct)
    ) |>
    dplyr::mutate(rank = dplyr::row_number()) |>
    dplyr::filter(.data$rank <= 2) |>
    dplyr::transmute(
      landing_site = .data$landing_site,
      year_month = .data$year_month,
      metric_type = "species_pct",
      metric_value = .data$species_pct,
      gear_type = NA_character_,
      species = .data$species,
      rank = .data$rank
    ) |>
    dplyr::ungroup()

  fishery_metrics <- dplyr::bind_rows(
    site_level_metrics,
    predominant_gear_metrics,
    pct_main_gear_metrics,
    cpue_metrics,
    rpue_metrics,
    species_metrics
  ) |>
    dplyr::arrange(.data$landing_site, .data$year_month, .data$metric_type)

  return(fishery_metrics)
}

#' Get Airtable Form ID from KoBoToolbox Asset ID
#'
#' @description
#' Retrieves the Airtable record ID for a form based on its KoBoToolbox asset ID.
#'
#' @details
#' Fails loudly when the lookup does not resolve to exactly one record. A
#' missing environment variable makes `kobo_asset_id` an empty string, which
#' would otherwise return `character(0)` and silently degrade every downstream
#' asset filter into one that matches nothing.
#'
#' @param kobo_asset_id Character. The KoBoToolbox asset ID to match.
#' @param conf Configuration object from read_config().
#'
#' @return Character. The Airtable record ID for the matching form.
#' @keywords preprocessing helper
#' @export
get_airtable_form_id <- function(kobo_asset_id = NULL, conf = NULL) {
  if (
    length(kobo_asset_id) != 1 || is.na(kobo_asset_id) || !nzchar(kobo_asset_id)
  ) {
    stop(
      "`kobo_asset_id` must be a single non-empty string (got ",
      class(kobo_asset_id)[1],
      " of length ",
      length(kobo_asset_id),
      "). Check the matching `asset_id` entry in config.yml and that its ",
      "environment variable is set.",
      call. = FALSE
    )
  }

  airtable_id <-
    airtable_to_df(
      base_id = conf$metadata$airtable$frame$base_id,
      table_name = "forms",
      token = conf$metadata$airtable$token
    ) |>
    janitor::clean_names() |>
    dplyr::filter(.data$form_id == kobo_asset_id) |>
    dplyr::pull(.data$airtable_id) |>
    unique()

  if (length(airtable_id) != 1) {
    stop(
      "Expected exactly 1 Airtable `forms` record for kobo asset id '",
      kobo_asset_id,
      "', found ",
      length(airtable_id),
      ".",
      call. = FALSE
    )
  }

  airtable_id
}

#' Build a Form-ID Match Pattern for Airtable Asset Tables
#'
#' @description
#' Builds the regular expression used to select the rows of an Airtable asset
#' table (`taxa`, `gear`, `vessels`, `sites`, `geo`) that belong to one or more
#' forms.
#'
#' @details
#' `form_id` in the assets snapshot is a *linked-record* field. [airtable_to_df()]
#' collapses it with `paste(collapse = ", ")`, so a record shared by three forms
#' arrives as a single string `"recA, recB, recC"`. Selecting a form's records
#' therefore needs a whole-element match rather than a substring test.
#'
#' Both degenerate inputs are rejected rather than tolerated, because both fail
#' silently downstream: a zero-length id makes `paste0()` recycle to a pattern
#' that matches only empty strings (every asset table comes back empty and every
#' join yields `NA`), and a multi-element pattern makes [stringr::str_detect()]
#' recycle element-wise against the data instead of testing alternatives.
#'
#' @param form_ids Character vector of Airtable form record IDs, e.g. the output
#'   of one or more [get_airtable_form_id()] calls.
#'
#' @return A length-1 character string: a regex matching any of `form_ids` as a
#'   whole element of a comma-separated list.
#'
#' @examples
#' form_id_pattern("recAAAAAAAAAAAAAA")
#' form_id_pattern(c("recAAAAAAAAAAAAAA", "recBBBBBBBBBBBBBB"))
#'
#' @keywords preprocessing helper
#' @export
form_id_pattern <- function(form_ids) {
  form_ids <- unique(form_ids[!is.na(form_ids) & nzchar(form_ids)])

  if (length(form_ids) == 0) {
    stop(
      "No Airtable form record id to filter assets on. Filtering on an empty ",
      "id silently returns zero asset rows, so this is an error rather than a ",
      "warning.",
      call. = FALSE
    )
  }

  paste0(
    "(^|,\\s*)(",
    paste(stringr::str_escape(form_ids), collapse = "|"),
    ")(\\s*,|$)"
  )
}

#' Map Survey Labels to Standardized Taxa, Gear, and Vessel Names
#'
#' @description
#' Converts local species, gear, and vessel labels from surveys to standardized names using
#' Airtable reference tables. Replaces catch_taxon with scientific_name and alpha3_code,
#' and replaces local gear and vessel names with standardized types.
#'
#' @param data A data frame with preprocessed survey data containing catch_taxon, gear,
#'   vessel_type, and landing_site columns.
#' @param taxa_mapping A data frame from Airtable taxa table with survey_label, alpha3_code,
#'   and scientific_name columns.
#' @param gear_mapping A data frame from Airtable gears table with survey_label and
#'   standard_name columns.
#' @param vessels_mapping A data frame from Airtable vessels table with survey_label and
#'   standard_name columns.
#' @param sites_mapping A data frame from Airtable landing_sites table with site_code and
#'   site columns.
#' @param geo_mapping A data frame from Airtable geo table with GAUL codes and names
#'
#'
#' @return A tibble with catch_taxon replaced by scientific_name and alpha3_code, gear and
#'   vessel_type replaced by standardized names, and landing_site replaced by the full site name.
#'   Records without matches will have NA values.
#'
#' @details
#' This function is called within `preprocess_landings()` after processing raw survey data.
#' The mapping tables are retrieved from Airtable frame base and filtered by
#' form ID before being passed to this function.
#'
#' @keywords preprocessing helper
#' @export
map_surveys <- function(
  data = NULL,
  taxa_mapping = NULL,
  gear_mapping = NULL,
  vessels_mapping = NULL,
  sites_mapping = NULL,
  geo_mapping = NULL
) {
  data |>
    dplyr::left_join(geo_mapping, by = c("district" = "survey_label")) |>
    # `country` is stripped from every asset table before it reaches here (it
    # is carried on all of taxa/gear/vessels/geo and would otherwise collide
    # across the successive joins), so tolerate its absence rather than
    # demanding it.
    dplyr::select(
      -dplyr::any_of(c("form_id", "district_code", "country"))
    ) |>
    dplyr::relocate(
      "gaul_1_name",
      "gaul_1_code",
      "gaul_2_name",
      "gaul_2_code",
      .after = "district"
    ) |>
    dplyr::left_join(taxa_mapping, by = c("catch_taxon" = "survey_label")) |>
    dplyr::select(-c("catch_taxon", "form_id", "english_name")) |>
    dplyr::relocate("scientific_name", .after = "n_catch") |>
    dplyr::relocate("alpha3_code", .after = "scientific_name") |>
    dplyr::left_join(gear_mapping, by = c("gear" = "survey_label")) |>
    dplyr::select(-c("gear", "form_id")) |>
    dplyr::relocate("standard_name", .after = "vessel_type") |>
    dplyr::rename(gear = "standard_name") |>
    dplyr::left_join(
      vessels_mapping,
      by = c("vessel_type" = "survey_label")
    ) |>
    dplyr::select(-c("vessel_type", "form_id")) |>
    dplyr::relocate("standard_name", .after = "habitat") |>
    dplyr::rename(vessel_type = "standard_name") |>
    dplyr::left_join(
      sites_mapping,
      by = c("landing_site" = "site_code", "gaul_2_code")
    ) |>
    dplyr::select(-c("landing_site", "form_id")) |>
    dplyr::relocate("site", .after = "district") |>
    dplyr::rename(landing_site = "site")
}


#' Fetch and Filter Asset Data from Airtable
#'
#' @description
#' Retrieves data from a specified Airtable table and filters it based on form ID.
#' Handles cases where form_id column contains multiple comma-separated IDs.
#'
#' @param table_name Character. Name of the Airtable table to fetch.
#' @param select_cols Character vector. Column names to select from the table.
#' @param form Character. Form ID to filter by.
#' @param conf Configuration object from read_config().
#'
#' @return A filtered and selected data frame from Airtable containing only rows where
#'   the form_id field contains the specified form ID.
#'
#' @details
#' This function uses string detection to handle multi-valued form_id fields that may
#' contain comma-separated lists of form IDs.
#'
#' @keywords preprocessing helper
#' @export
fetch_asset <- function(
  table_name = NULL,
  select_cols = NULL,
  form = NULL,
  conf = NULL
) {
  airtable_to_df(
    base_id = conf$metadata$airtable$frame$base_id,
    table_name = table_name,
    token = conf$metadata$airtable$token
  ) |>
    janitor::clean_names() |>
    # Filter rows where form_id contains the target ID
    dplyr::filter(stringr::str_detect(
      .data$form_id,
      stringr::fixed(form)
    )) |>
    dplyr::select(dplyr::all_of(select_cols))
}

#' Preprocess General Survey Information for ADNAP
#'
#' Processes general survey information from ADNAP KoBoToolbox forms including
#' trip details, fisher counts, vessel information, and survey metadata.
#'
#' @param data A data frame containing raw ADNAP survey data
#'
#' @return A data frame with processed general survey information including:
#'   submission_id, dates, location, gear, trip details, fisher counts, etc.
#'
#' @keywords preprocessing
#' @export
preprocess_general_adnap <- function(data = NULL) {
  general_info <-
    data %>%
    dplyr::rename_with(~ stringr::str_remove(., "group_general/")) %>%
    dplyr::rename_with(~ stringr::str_remove(., "group_trip/")) %>%
    dplyr::rename_with(~ stringr::str_remove(., "no_fishers/")) %>%
    dplyr::rename_with(
      ~ stringr::str_remove(., "group_conservation_trading/")
    ) %>%
    dplyr::select(
      "submission_id",
      submitted_by = "_submitted_by",
      submission_date = "today",
      "landing_date",
      province = "provincia",
      dplyr::starts_with("district_"),
      dplyr::contains("landing_site"),
      "collect_data_today",
      "survey_activity",
      dplyr::contains("fishing_days_week"),
      "has_boat",
      "vessel_type",
      "propulsion_gear",
      "fuel_L",
      "has_PDS",
      "boat_pds",
      "habitat",
      "fishing_ground",
      "gear",
      "mesh_size",
      "fishing_start",
      "fishing_end",
      dplyr::ends_with("_fishers"),
      "catch_outcome",
      "conservation",
      "catch_use",
      "trader",
      "catch_price",
      "happiness_rating"
    ) %>%
    dplyr::mutate(
      landing_site = dplyr::coalesce(
        !!!dplyr::select(., dplyr::contains("landing_site"))
      ),
      district = dplyr::coalesce(
        !!!dplyr::select(., dplyr::contains("district_"))
      )
    ) |>
    dplyr::select(
      -dplyr::contains("landing_site_"),
      -dplyr::contains("district_")
    ) |>
    dplyr::relocate("district", .after = "province") |>
    dplyr::relocate("landing_site", .after = "district") |>
    # dplyr::mutate(landing_code = dplyr::coalesce(.data$landing_site_palma, .data$landing_site_mocimboa)) %>%
    # tidyr::separate(.data$gps,
    #  into = c("lat", "lon", "drop1", "drop2"),
    #  sep = " "
    # ) %>%
    # dplyr::relocate("landing_code", .after = "district") %>%
    dplyr::mutate(
      landing_date = lubridate::as_date(.data$landing_date),
      submission_date = lubridate::as_date(.data$submission_date),
      fishing_start = lubridate::as_datetime(.data$fishing_start),
      fishing_end = lubridate::as_datetime(.data$fishing_end),
      trip_duration = as.numeric(difftime(
        .data$fishing_end,
        .data$fishing_start,
        units = "hours"
      )),
      dplyr::across(
        c(
          dplyr::contains("fishing_days_week"),
          "catch_price",
          dplyr::ends_with("_fishers")
        ),
        ~ as.double(.x)
      )
    )

  return(general_info)
}

#' Process Version Data Helper Function
#'
#' Internal helper function to process catch and general info for a specific survey version
#'
#' @param catch_info Processed catch information
#' @param asfis ASFIS species data
#' @param conf Pipeline configuration, as returned by [read_config()]. Supplies
#'   the pinned FishBase/SeaLifeBase releases under `metadata:fishbase`.
#'
#' @return Combined and processed survey data
#' @keywords internal
process_version_data <- function(
  catch_info = NULL,
  asfis = NULL,
  conf = read_config()
) {
  # Releases are pinned in config. Left at "latest", a container rebuild can
  # silently change published catch.
  #
  # The former tryCatch fallback here read inst/length_weight_params.rds, which
  # is not in the package -- it could only ever fail, while hiding the original
  # error behind it.
  lwcoeffs <- getLWCoeffs(
    taxa_list = unique(catch_info$catch_taxon),
    asfis_list = asfis,
    fb_version = conf$metadata$fishbase$fishbase_version %||% "latest",
    slb_version = conf$metadata$fishbase$sealifebase_version %||% "latest",
    fao_areas = conf$metadata$fishbase$fao_areas %||% 51,
    inland_fao_areas = conf$metadata$fishbase$inland_fao_areas,
    taxa_lengths = coasts::download_parquet_from_cloud(
      prefix = conf$metadata$fishbase$taxa_enriched$file_prefix,
      provider = conf$storage$google$key,
      options = conf$storage$google$options_coasts
    )
  )

  # FLY now also resolves from FishBase, so replace rather than append -- two
  # rows would duplicate the join key. The manual value stays authoritative,
  # since the two disagree by roughly 2.5x and switching needs its own review.
  fly_lwcoeffs <- dplyr::tibble(
    catch_taxon = "FLY",
    n = 0,
    lw_a = 0.00631,
    lw_b = 3.05
  )
  lwcoeffs$lw <- lwcoeffs$lw |>
    dplyr::filter(.data$catch_taxon != "FLY") |>
    dplyr::bind_rows(fly_lwcoeffs)

  # Assert after the manual coefficients are pooled in, so FLY counts as covered
  assert_taxa_coverage(
    taxa_list = unique(catch_info$catch_taxon),
    lw = lwcoeffs$lw
  )

  catch_df <-
    calculate_catch_adnap(catch_data = catch_info, lwcoeffs = lwcoeffs$lw) |>
    dplyr::left_join(lwcoeffs$ml, by = "catch_taxon") |>
    dplyr::mutate(
      catch_kg = dplyr::if_else(
        .data$count_method == "3",
        .data$catch_weight,
        .data$catch_kg
      )
    ) |>
    dplyr::select(-c("catch_weight", "count_method"))

  return(catch_df)
}


#' Standardize Enumerator Names
#'
#' Cleans and standardizes enumerator names by removing special characters,
#' fixing typos, and matching similar names using string distance.
#'
#' @param data A data frame with columns 'submission_id' and 'enumerator_name'
#' @param max_distance Maximum Levenshtein distance for matching similar names.
#'   Lower values are stricter. Default is 3.
#'
#' @return A data frame with two columns: 'submission_id' and 'enumerator_name_clean'
#'
#' @details
#' The function:
#' - Removes numbers and special characters
#' - Converts to lowercase
#' - Removes extra whitespace
#' - Marks single-word entries as "undefined"
#' - Matches similar names (e.g., "john smith" and "jhon smith")
#' - Returns the shorter/alphabetically first variant as the standard name
#'
#' @keywords preprocessing helper
#' @examples
#' \dontrun{
#' clean_names <- standardize_enumerator_names(raw_dat, max_distance = 2)
#' }
#'
#' @export
standardize_enumerator_names <- function(data = NULL, max_distance = 3) {
  # Step 1: Clean the names
  cleaned_data <- data |>
    dplyr::select(
      "submission_id",
      enumerator_name = "group_general/NOME_DO_AMOSTRADOR"
    ) |>
    dplyr::mutate(
      cleaned_name = stringr::str_replace_all(
        .data$enumerator_name,
        "[^a-zA-Z ]",
        ""
      ),
      cleaned_name = stringr::str_squish(.data$cleaned_name),
      cleaned_name = stringr::str_trim(.data$cleaned_name),
      cleaned_name = tolower(.data$cleaned_name),
      cleaned_name = dplyr::if_else(
        stringr::str_detect(.data$cleaned_name, "\\s"),
        .data$cleaned_name,
        "undefined"
      ),
      cleaned_name = stringr::str_replace_all(.data$cleaned_name, "\\s+", "")
    )

  # Step 2: Get unique names for matching
  unique_names <- cleaned_data |>
    dplyr::filter(.data$cleaned_name != "undefined") |>
    dplyr::distinct(.data$cleaned_name) |>
    dplyr::pull(.data$cleaned_name)

  # Step 3: Find similar names and create mapping
  dist_matrix <- stringdist::stringdistmatrix(unique_names, method = "lv")
  dist_matrix <- as.matrix(dist_matrix)
  similar_idx <- which(
    dist_matrix <= max_distance & dist_matrix > 0,
    arr.ind = TRUE
  )
  similar_idx <- similar_idx[
    similar_idx[, 1] < similar_idx[, 2],
    ,
    drop = FALSE
  ]

  # Create name mapping
  name_mapping <- data.frame(
    cleaned_name = unique_names,
    standardized_name = unique_names,
    stringsAsFactors = FALSE
  )

  # Standardize to shorter/earlier name
  if (nrow(similar_idx) > 0) {
    for (i in 1:nrow(similar_idx)) {
      idx1 <- similar_idx[i, 1]
      idx2 <- similar_idx[i, 2]

      name1 <- unique_names[idx1]
      name2 <- unique_names[idx2]

      if (
        nchar(name1) < nchar(name2) ||
          (nchar(name1) == nchar(name2) && name1 < name2)
      ) {
        name_mapping$standardized_name[
          name_mapping$cleaned_name == name2
        ] <- name1
      } else {
        name_mapping$standardized_name[
          name_mapping$cleaned_name == name1
        ] <- name2
      }
    }
  }

  # Step 4: Apply mapping and return final result
  final_data <- cleaned_data |>
    dplyr::left_join(name_mapping, by = "cleaned_name") |>
    dplyr::mutate(
      enumerator_name_clean = dplyr::coalesce(
        .data$standardized_name,
        .data$cleaned_name
      )
    ) |>
    dplyr::select("submission_id", "enumerator_name_clean")

  return(final_data)
}
