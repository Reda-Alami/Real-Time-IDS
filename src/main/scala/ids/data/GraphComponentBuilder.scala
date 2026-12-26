package ids.data

import org.apache.spark.graphx._
import org.apache.spark.sql.{DataFrame, SparkSession}
import org.apache.spark.sql.expressions.Window
import org.apache.spark.sql.functions._
import org.apache.spark.storage.StorageLevel

object GraphComponentBuilder {

  val OutputPath =
    "runtime/split_components.parquet"

  // ==========================================
  // 1. BUILD RELATIONS BETWEEN FEATURE GROUPS
  // ==========================================

  def buildLinks(df: DataFrame): DataFrame = {

    val signatures = DuplicateAudit
      .withFeatureGroup(df)
      .select(
        "flow_id",
        "timestamp_raw",
        "feature_group_id"
      )
      .filter(
        col("flow_id").isNotNull &&
          col("timestamp_raw").isNotNull &&
          length(trim(col("flow_id"))) > 0 &&
          length(trim(col("timestamp_raw"))) > 0
      )
      .distinct()

    val relatedWindow = Window.partitionBy(
      "flow_id",
      "timestamp_raw"
    )

    signatures
      .withColumn(
        "anchor_group",
        min("feature_group_id")
          .over(relatedWindow)
      )
      .filter(
        col("feature_group_id") =!=
          col("anchor_group")
      )
      .select(
        col("anchor_group").as("src"),
        col("feature_group_id").as("dst")
      )
      .distinct()
  }

  // ==========================================
  // 2. MAIN GRAPHX EXECUTION
  // ==========================================

  def main(args: Array[String]): Unit = {

    val spark = SparkSession.builder()
      .appName("IDS GraphX Connected Components")
      .master("local[2]")
      .config("spark.sql.shuffle.partitions", "64")
      .config("spark.sql.codegen.wholeStage", "false")
      .getOrCreate()

    import spark.implicits._

    spark.sparkContext.setLogLevel("WARN")

    val start = System.nanoTime()

    try {

      println("====================================")
      println("IDS - GRAPHX CONNECTED COMPONENTS")
      println("====================================")

      val df = spark.read.parquet(
        CleanedDatasetExport.OutputPath
      )

      DatasetSplitter.validateFeatures(df)

      // ======================================
      // 3. BUILD GRAPH LINKS
      // ======================================

      println("Building feature group relationships...")

      val links = buildLinks(df)
        .persist(StorageLevel.DISK_ONLY)

      val edgeCount = links.count()

      println(s"Graph edges: $edgeCount")

      require(
        edgeCount > 0,
        "No graph relationships detected"
      )

      // ======================================
      // 4. CREATE VERTEX IDENTIFIERS
      // ======================================

      val vertices = links
        .select(
          col("src").as("feature_group_id")
        )
        .union(
          links.select(
            col("dst").as("feature_group_id")
          )
        )
        .distinct()
        .withColumn(
          "vertex_id",
          xxhash64(col("feature_group_id"))
        )
        .persist(StorageLevel.DISK_ONLY)

      val vertexCount = vertices.count()

      val distinctIds = vertices
        .select("vertex_id")
        .distinct()
        .count()

      require(
        distinctIds == vertexCount,
        "Vertex identifier collision detected"
      )

      println(s"Graph vertices: $vertexCount")
      println("Vertex ID validation: SUCCESS")

      // ======================================
      // 5. CONVERT RELATIONS TO GRAPHX EDGES
      // ======================================

      val edges = links.select(

        xxhash64(col("src"))
          .as("src_id"),

        xxhash64(col("dst"))
          .as("dst_id")

      ).rdd.map { row =>

        Edge(
          row.getLong(0),
          row.getLong(1),
          1
        )
      }

      // ======================================
      // 6. CONSTRUCT THE GRAPH
      // ======================================

      val graph = Graph.fromEdges(
        edges,
        0,
        edgeStorageLevel =
          StorageLevel.MEMORY_AND_DISK,
        vertexStorageLevel =
          StorageLevel.MEMORY_AND_DISK
      ).partitionBy(
        PartitionStrategy.EdgePartition2D,
        32
      )

      println("Graph construction: SUCCESS")

      // ======================================
      // 7. CONNECTED COMPONENTS
      // ======================================

      println("Running GraphX Connected Components...")

      val connected = graph.connectedComponents()

      val components = connected.vertices
        .map { case (vertexId, componentId) =>

          (vertexId, componentId)

        }.toDF(
          "vertex_id",
          "component_vertex_id"
        )

      // Map vertex IDs back to feature signatures.

      val membership = vertices
        .join(
          components,
          Seq("vertex_id"),
          "inner"
        )
        .select(
          "feature_group_id",
          "component_vertex_id"
        )
        .persist(StorageLevel.DISK_ONLY)

      require(
        membership.count() == vertexCount,
        "Incomplete component assignment"
      )

      links.unpersist()
      vertices.unpersist()

      graph.unpersist()
      connected.unpersist()

      // ======================================
      // 8. CANONICAL COMPONENT IDENTIFIER
      // ======================================

      val canonicalComponents = membership
        .groupBy("component_vertex_id")
        .agg(

          min("feature_group_id")
            .as("component_id"),

          count(lit(1))
            .as("component_size")

        )

      val mapping = membership
        .join(
          canonicalComponents.select(
            "component_vertex_id",
            "component_id"
          ),
          Seq("component_vertex_id"),
          "inner"
        )
        .select(
          "feature_group_id",
          "component_id"
        )

      // ======================================
      // 9. SAVE COMPONENT MAPPING
      // ======================================

      mapping.write
        .mode("errorifexists")
        .option("compression", "snappy")
        .parquet(OutputPath)

      membership.unpersist()

      // ======================================
      // 10. VERIFY SAVED COMPONENTS
      // ======================================

      val saved = spark.read.parquet(
        OutputPath
      )

      val mappedVertices = saved.count()

      require(
        mappedVertices == vertexCount,
        "Component mapping record count mismatch"
      )

      val componentSizes = saved
        .groupBy("component_id")
        .agg(
          count(lit(1))
            .as("component_size")
        )

      val summary = componentSizes.agg(

        count(lit(1))
          .as("connected_components"),

        max("component_size")
          .as("largest_component"),

        sum("component_size")
          .as("total_linked_vertices")

      )

      println("========== GRAPH STATISTICS ==========")

      println(s"Vertices: $vertexCount")
      println(s"Edges: $edgeCount")
      println(s"Mapped vertices: $mappedVertices")

      println("========== COMPONENT SUMMARY ==========")

      summary.show(false)

      println("========== TOP 10 COMPONENTS ==========")

      componentSizes
        .orderBy(desc("component_size"))
        .select("component_size")
        .show(10, false)

      println("Component mapping verification: SUCCESS")

      println(s"Parquet mapping: $OutputPath")

      val elapsed =
        (System.nanoTime() - start) / 1e9

      println("====================================")
      println("GRAPHX CONNECTED COMPONENTS: SUCCESS")
      println(f"Execution time: $elapsed%.2f seconds")
      println("====================================")

    } finally {

      spark.stop()

    }
  }
}