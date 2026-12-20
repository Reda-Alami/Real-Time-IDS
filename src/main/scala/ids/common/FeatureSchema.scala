package ids.common

object FeatureSchema {

  // Metadata excluded from the initial feature vector

  val METADATA_COLUMNS: Array[String] = Array(
    "event_id",
    "flow_id",
    "source_ip",
    "destination_ip",
    "source_port",
    "destination_port",
    "protocol",
    "timestamp_raw",
    "source_file"
  )

  // Optional network features

  val NETWORK_FEATURES: Array[String] = Array(
    "source_port",
    "destination_port",
    "protocol"
  )

  // Baseline flow statistics

  val FLOW_FEATURES: Array[String] = Array(

    // Flow characteristics
    "flow_duration",
    "total_fwd_packets",
    "total_backward_packets",
    "total_length_of_fwd_packets",
    "total_length_of_bwd_packets",

    // Forward packet statistics
    "fwd_packet_length_max",
    "fwd_packet_length_min",
    "fwd_packet_length_mean",
    "fwd_packet_length_std",

    // Backward packet statistics
    "bwd_packet_length_max",
    "bwd_packet_length_min",
    "bwd_packet_length_mean",
    "bwd_packet_length_std",

    // Flow rates
    "flow_bytes_per_second",
    "flow_packets_per_second",

    // Flow inter-arrival time
    "flow_iat_mean",
    "flow_iat_std",
    "flow_iat_max",
    "flow_iat_min",

    // Forward inter-arrival time
    "fwd_iat_total",
    "fwd_iat_mean",
    "fwd_iat_std",
    "fwd_iat_max",
    "fwd_iat_min",

    // Backward inter-arrival time
    "bwd_iat_total",
    "bwd_iat_mean",
    "bwd_iat_std",
    "bwd_iat_max",
    "bwd_iat_min",

    // Flags and headers
    "fwd_psh_flags",
    "bwd_psh_flags",
    "fwd_urg_flags",
    "bwd_urg_flags",
    "fwd_header_length",
    "bwd_header_length",

    // Directional packet rates
    "fwd_packets_per_second",
    "bwd_packets_per_second",

    // Packet statistics
    "min_packet_length",
    "max_packet_length",
    "packet_length_mean",
    "packet_length_std",
    "packet_length_variance",

    // TCP flags
    "fin_flag_count",
    "syn_flag_count",
    "rst_flag_count",
    "psh_flag_count",
    "ack_flag_count",
    "urg_flag_count",
    "cwe_flag_count",
    "ece_flag_count",

    // Ratios and segment statistics
    "down_up_ratio",
    "average_packet_size",
    "avg_fwd_segment_size",
    "avg_bwd_segment_size",

    // Bulk statistics
    "fwd_avg_bytes_bulk",
    "fwd_avg_packets_bulk",
    "fwd_avg_bulk_rate",
    "bwd_avg_bytes_bulk",
    "bwd_avg_packets_bulk",
    "bwd_avg_bulk_rate",

    // Subflow statistics
    "subflow_fwd_packets",
    "subflow_fwd_bytes",
    "subflow_bwd_packets",
    "subflow_bwd_bytes",

    // TCP window statistics
    "init_win_bytes_forward",
    "init_win_bytes_backward",
    "act_data_pkt_fwd",
    "min_seg_size_forward",

    // Active time statistics
    "active_mean",
    "active_std",
    "active_max",
    "active_min",

    // Idle time statistics
    "idle_mean",
    "idle_std",
    "idle_max",
    "idle_min"
  )

  // All numerical candidates

  val ALL_NUMERIC_FEATURES: Array[String] =
    NETWORK_FEATURES ++ FLOW_FEATURES

  // Initial model inputs

  val BASELINE_FEATURES: Array[String] =
    FLOW_FEATURES.clone()

  // Features requiring missing-value handling

  val IMPUTATION_COLUMNS: Array[String] = Array(
    "flow_bytes_per_second",
    "flow_packets_per_second"
  )

  // Target columns

  val ORIGINAL_LABEL = "label"

  val BINARY_LABEL = "binary_label"

  val FEATURES_COL = "features"

  // Schema integrity checks

  require(
    FLOW_FEATURES.length == 76,
    "Expected 76 flow features"
  )

  require(
    ALL_NUMERIC_FEATURES.length == 79,
    "Expected 79 numerical candidates"
  )

  require(
    ALL_NUMERIC_FEATURES.distinct.length ==
      ALL_NUMERIC_FEATURES.length,
    "Duplicate numerical features detected"
  )

  require(
    !ALL_NUMERIC_FEATURES.contains(ORIGINAL_LABEL) &&
      !ALL_NUMERIC_FEATURES.contains(BINARY_LABEL),
    "Target leakage detected"
  )

  def getFeatures(
                   includeNetworkMetadata: Boolean = false
                 ): Array[String] = {

    if (includeNetworkMetadata)
      ALL_NUMERIC_FEATURES.clone()
    else
      BASELINE_FEATURES.clone()
  }

  def printSummary(): Unit = {

    println("====================================")
    println("IDS FEATURE SCHEMA")
    println("====================================")

    println(s"Flow features: ${FLOW_FEATURES.length}")

    println(s"Network features: ${NETWORK_FEATURES.length}")

    println(
      s"Numerical candidates: ${ALL_NUMERIC_FEATURES.length}"
    )

    println(
      s"Baseline features: ${BASELINE_FEATURES.length}"
    )

    println(
      s"Imputation columns: ${IMPUTATION_COLUMNS.length}"
    )

    println("Feature schema validation: SUCCESS")
  }
}