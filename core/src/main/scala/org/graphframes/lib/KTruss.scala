/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License.  You may obtain a copy of the License at
 *
 *    http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.graphframes.lib

import org.apache.spark.sql.DataFrame
import org.apache.spark.sql.functions._
import org.apache.spark.storage.StorageLevel
import org.graphframes.GraphFrame
import org.graphframes.Logging
import org.graphframes.WithIntermediateStorageLevel

/**
 * K-Truss algorithm for GraphFrames.
 *
 * A k-truss is the maximal subgraph in which every edge participates in at least (k-2) triangles
 * within that subgraph. The algorithm iteratively removes edges that don't meet the triangle
 * support requirement until convergence.
 *
 * This algorithm:
 *   - Ignores edge direction (treats the graph as undirected)
 *   - Ignores self-loops
 *   - Handles duplicate edges by considering them only once
 *   - Returns an empty graph if no k-truss exists
 *
 * The returned GraphFrame contains only the vertices and edges that belong to the k-truss.
 *
 * @param graph
 *   The input GraphFrame
 */
class KTruss private[graphframes] (private val graph: GraphFrame)
    extends Arguments
    with Serializable
    with WithIntermediateStorageLevel {

  private var k: Int = 3

  /**
   * Sets the value of k for the k-truss computation. Must be at least 3, since a 2-truss would
   * require edges to participate in 0 triangles, which is trivially all edges.
   *
   * @param value
   *   The value of k (must be >= 3)
   * @return
   *   this KTruss instance
   */
  def setK(value: Int): this.type = {
    require(value >= 3, s"k must be at least 3, but got $value")
    k = value
    this
  }

  /**
   * Gets the current value of k.
   *
   * @return
   *   The value of k
   */
  def getK: Int = k

  /**
   * Runs the k-truss algorithm and returns the k-truss subgraph.
   *
   * @return
   *   A GraphFrame containing only the vertices and edges that belong to the k-truss
   */
  def run(): GraphFrame = {
    KTruss.run(graph, k, intermediateStorageLevel)
  }
}

private object KTruss extends Logging with Serializable {
  import org.graphframes.GraphFrame._

  // Column names used internally
  private val EDGE_SRC = "edge_src"
  private val EDGE_DST = "edge_dst"
  private val TRIANGLE_COUNT = "triangle_count"
  private val NEIGHBOR = "neighbor"

  /**
   * Prepares the graph for k-truss computation by:
   *   - Removing self-loops
   *   - Normalizing edges so that src < dst (to treat the graph as undirected)
   *   - Removing duplicate edges
   *
   * @param graph
   *   The input GraphFrame
   * @return
   *   A prepared GraphFrame with normalized, deduplicated edges and no isolated vertices
   */
  private def prepareGraph(graph: GraphFrame): GraphFrame = {
    // Remove self-loops and normalize edges so src < dst
    val normalizedEdges = graph.edges
      .filter(col(SRC) =!= col(DST))
      .select(
        when(col(SRC) < col(DST), col(SRC)).otherwise(col(DST)).as(SRC),
        when(col(SRC) < col(DST), col(DST)).otherwise(col(SRC)).as(DST))
      .distinct()

    // Create graph with only id column for vertices
    GraphFrame(graph.vertices.select(ID), normalizedEdges).dropIsolatedVertices()
  }

  /**
   * Counts the number of triangles each edge participates in.
   *
   * For an edge (u, v), a triangle exists if there is a vertex w such that both edges (u, w) and
   * (v, w) exist in the graph.
   *
   * @param edges
   *   The edges DataFrame with columns src and dst (normalized so src < dst)
   * @param storageLevel
   *   Storage level for intermediate results
   * @return
   *   DataFrame with columns (edge_src, edge_dst, triangle_count)
   */
  private def countTrianglesPerEdge(
      edges: DataFrame,
      storageLevel: StorageLevel): DataFrame = {
    // Build neighbor lists for each vertex
    // Since edges are normalized (src < dst), we need to consider both directions
    val neighborsFromSrc = edges.select(col(SRC).as(ID), col(DST).as(NEIGHBOR))
    val neighborsFromDst = edges.select(col(DST).as(ID), col(SRC).as(NEIGHBOR))
    val allNeighbors = neighborsFromSrc.union(neighborsFromDst)

    val neighborSets = allNeighbors
      .groupBy(ID)
      .agg(collect_set(NEIGHBOR).as("neighbors"))
      .persist(storageLevel)

    // For each edge (src, dst), count common neighbors
    val edgesWithSrcNeighbors = edges
      .join(
        neighborSets.select(col(ID).as(EDGE_SRC), col("neighbors").as("src_neighbors")),
        col(SRC) === col(EDGE_SRC))
      .drop(EDGE_SRC)

    val edgesWithBothNeighbors = edgesWithSrcNeighbors
      .join(
        neighborSets.select(col(ID).as(EDGE_DST), col("neighbors").as("dst_neighbors")),
        col(DST) === col(EDGE_DST))
      .drop(EDGE_DST)

    // Count triangles as the number of common neighbors
    val triangleCounts = edgesWithBothNeighbors
      .withColumn(
        TRIANGLE_COUNT,
        size(array_intersect(col("src_neighbors"), col("dst_neighbors"))))
      .select(col(SRC).as(EDGE_SRC), col(DST).as(EDGE_DST), col(TRIANGLE_COUNT))
      .persist(storageLevel)

    // Materialize and clean up
    triangleCounts.count()
    neighborSets.unpersist()

    triangleCounts
  }

  /**
   * Main k-truss algorithm implementation.
   *
   * @param graph
   *   The input GraphFrame
   * @param k
   *   The value of k (minimum triangles per edge = k-2)
   * @param storageLevel
   *   Storage level for intermediate results
   * @return
   *   The k-truss subgraph
   */
  private[lib] def run(
      graph: GraphFrame,
      k: Int,
      storageLevel: StorageLevel): GraphFrame = {

    val minTriangles = k - 2

    // Prepare the graph
    val preparedGraph = prepareGraph(graph)
    var currentEdges = preparedGraph.edges.persist(storageLevel)

    // If no edges remain after preparation, return empty graph
    if (currentEdges.isEmpty) {
      val emptyVertices = graph.vertices.limit(0)
      val emptyEdges = graph.edges.limit(0)
      return GraphFrame(emptyVertices, emptyEdges)
    }

    var changed = true
    var iteration = 0

    while (changed) {
      iteration += 1
      logDebug(s"K-truss iteration $iteration")

      // Count triangles for each edge
      val triangleCounts = countTrianglesPerEdge(currentEdges, storageLevel)

      // Filter edges that have at least (k-2) triangles
      val filteredEdges = triangleCounts
        .filter(col(TRIANGLE_COUNT) >= lit(minTriangles))
        .select(col(EDGE_SRC).as(SRC), col(EDGE_DST).as(DST))
        .persist(storageLevel)

      val previousCount = currentEdges.count()
      val newCount = filteredEdges.count()

      // Clean up
      triangleCounts.unpersist()
      currentEdges.unpersist()

      currentEdges = filteredEdges

      // Check if any edges were removed
      changed = newCount < previousCount

      logDebug(s"K-truss iteration $iteration: $previousCount -> $newCount edges")

      // If no edges remain, we're done
      if (newCount == 0) {
        changed = false
      }
    }

    // Build the final k-truss graph
    if (currentEdges.isEmpty) {
      // Return empty graph
      currentEdges.unpersist()
      val emptyVertices = graph.vertices.limit(0)
      val emptyEdges = graph.edges.limit(0)
      GraphFrame(emptyVertices, emptyEdges)
    } else {
      // Get the vertices that are part of the k-truss
      val trussVertexIds = currentEdges
        .select(col(SRC).as(ID))
        .union(currentEdges.select(col(DST).as(ID)))
        .distinct()

      // Filter original vertices to only those in the k-truss
      val trussVertices = graph.vertices
        .join(trussVertexIds, ID, "left_semi")

      // Map the normalized edges back to original edges
      // Since we normalized edges to have src < dst, we need to match with original edges
      val originalEdgesNormalized = graph.edges
        .filter(col(SRC) =!= col(DST))
        .withColumn(
          "norm_src",
          when(col(SRC) < col(DST), col(SRC)).otherwise(col(DST)))
        .withColumn(
          "norm_dst",
          when(col(SRC) < col(DST), col(DST)).otherwise(col(SRC)))

      val trussEdges = originalEdgesNormalized
        .join(
          currentEdges
            .select(col(SRC).as("match_src"), col(DST).as("match_dst")),
          col("norm_src") === col("match_src") && col("norm_dst") === col("match_dst"),
          "left_semi")
        .drop("norm_src", "norm_dst")

      currentEdges.unpersist()

      GraphFrame(trussVertices, trussEdges)
    }
  }
}
