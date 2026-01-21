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
 * Computes the k-truss subgraph of a graph.
 *
 * A k-truss subgraph is the maximal subgraph in which every edge participates in at least k-2
 * triangles within that subgraph.
 *
 * The algorithm is iterative:
 *   1. Start with all edges (removing self-loops)
 *   2. For each edge, count how many triangles it participates in
 *   3. Remove edges that participate in fewer than k-2 triangles
 *   4. Repeat until no more edges are removed (fixed point reached)
 *   5. Return the resulting GraphFrame with vertices and edges in the k-truss
 *
 * This implementation is deterministic and handles:
 *   - Self-loops (automatically removed)
 *   - Graphs with no k-truss (returns empty graph)
 *   - Undirected graphs (edges are treated as undirected)
 *
 * @param graph
 *   The input GraphFrame
 * @param k
 *   The truss parameter (k >= 3). Each edge must participate in at least k-2 triangles.
 */
class KTruss private[graphframes] (private val graph: GraphFrame, private val k: Int)
    extends Arguments
    with Serializable
    with WithIntermediateStorageLevel {

  require(k >= 3, s"k must be at least 3, but got $k")

  /**
   * Run the k-truss algorithm and return the resulting subgraph.
   *
   * @return
   *   GraphFrame containing only vertices and edges in the k-truss subgraph
   */
  def run(): GraphFrame = {
    KTruss.run(graph, k, intermediateStorageLevel)
  }
}

private object KTruss extends Logging {
  import org.graphframes.GraphFrame._

  /**
   * Prepare the graph for k-truss computation by:
   *   - Removing self-loops
   *   - Deduplicating edges (treating as undirected)
   *   - Normalizing edge direction (src < dst)
   */
  private def prepareGraph(graph: GraphFrame): GraphFrame = {
    // Dedup edges by flipping them to have SRC < DST
    // Remove self-loops
    val dedupedE = graph.edges
      .filter(col(SRC) =!= col(DST))
      .select(
        when(col(SRC) < col(DST), col(SRC)).otherwise(col(DST)).as(SRC),
        when(col(SRC) < col(DST), col(DST)).otherwise(col(SRC)).as(DST))
      .distinct()

    // Keep only vertices that appear in edges
    GraphFrame(graph.vertices.select(ID), dedupedE).dropIsolatedVertices()
  }

  /**
   * Count the number of triangles each edge participates in.
   *
   * For each edge (u,v), count the number of vertices w such that both edges (u,w) and (v,w)
   * exist in the graph, forming a triangle (u,v,w).
   *
   * @return
   *   DataFrame with columns (src, dst, triangle_count)
   */
  private def countTrianglesPerEdge(
      g: GraphFrame,
      intermediateStorageLevel: StorageLevel): DataFrame = {
    // Collect neighbors for each vertex
    val verticesWithNeighbors = g.aggregateMessages
      .setIntermediateStorageLevel(intermediateStorageLevel)
      .sendToSrc(col(DST))
      .sendToDst(col(SRC))
      .agg(collect_set(AggregateMessages.msg).alias("neighbors"))

    // For each edge, count common neighbors (which form triangles)
    val trianglesPerEdge = g.edges
      .join(
        verticesWithNeighbors.select(col(ID).alias("src_id"), col("neighbors").alias("src_neighbors")),
        col(SRC) === col("src_id"))
      .drop("src_id")
      .join(
        verticesWithNeighbors.select(col(ID).alias("dst_id"), col("neighbors").alias("dst_neighbors")),
        col(DST) === col("dst_id"))
      .drop("dst_id")
      .withColumn(
        "triangle_count",
        array_size(array_intersect(col("src_neighbors"), col("dst_neighbors"))))
      .select(col(SRC), col(DST), col("triangle_count"))

    verticesWithNeighbors.unpersist()
    trianglesPerEdge
  }

  /**
   * Run the k-truss algorithm.
   */
  def run(
      graph: GraphFrame,
      k: Int,
      intermediateStorageLevel: StorageLevel): GraphFrame = {
    require(k >= 3, s"k must be at least 3, but got $k")

    val minTriangles = k - 2
    var currentGraph = prepareGraph(graph)
    var iteration = 0
    var edgesRemoved = true

    while (edgesRemoved) {
      iteration += 1
      val currentEdgeCount = currentGraph.edges.count()

      if (currentEdgeCount == 0) {
        logInfo(s"k-truss: No edges remain after iteration $iteration")
        // Return empty graph
        val emptyVertices = graph.vertices.filter(lit(false))
        val emptyEdges = graph.edges.filter(lit(false))
        return GraphFrame(emptyVertices, emptyEdges)
      }

      logInfo(s"k-truss: Iteration $iteration, current edge count: $currentEdgeCount")

      // Count triangles per edge
      val triangleCounts = countTrianglesPerEdge(currentGraph, intermediateStorageLevel)
        .persist(intermediateStorageLevel)

      // Keep only edges with at least k-2 triangles
      val filteredEdges = triangleCounts
        .filter(col("triangle_count") >= minTriangles)
        .select(SRC, DST)
        .persist(intermediateStorageLevel)

      val newEdgeCount = filteredEdges.count()
      triangleCounts.unpersist()

      edgesRemoved = newEdgeCount < currentEdgeCount

      if (edgesRemoved) {
        logInfo(s"k-truss: Removed ${currentEdgeCount - newEdgeCount} edges in iteration $iteration")
        
        // Update graph with filtered edges
        currentGraph = GraphFrame(
          currentGraph.vertices.select(ID),
          filteredEdges
        ).dropIsolatedVertices()
        
        filteredEdges.unpersist()
      } else {
        logInfo(s"k-truss: Converged after $iteration iterations with $newEdgeCount edges")
        
        // Construct final result with original vertex and edge attributes
        val resultVertices = graph.vertices
          .join(currentGraph.vertices.select(ID), Seq(ID), "inner")
          .persist(intermediateStorageLevel)
        
        // Reconstruct edges with original attributes
        // We need to handle both directions since we normalized them
        val normalizedFilteredEdges = filteredEdges
          .withColumn("_min", least(col(SRC), col(DST)))
          .withColumn("_max", greatest(col(SRC), col(DST)))
          .select(col("_min"), col("_max"))
          .distinct()
        
        val originalEdgesNormalized = graph.edges
          .withColumn("_min", least(col(SRC), col(DST)))
          .withColumn("_max", greatest(col(SRC), col(DST)))
        
        val resultEdges = originalEdgesNormalized
          .join(
            (originalEdgesNormalized("_min") === normalizedFilteredEdges(SRC)) &&
              (originalEdgesNormalized("_max") === normalizedFilteredEdges(DST)),
            "inner")
          .drop("_min", "_max")
          .select(graph.edges.columns.map(c => col(c)): _*)
          .persist(intermediateStorageLevel)
        
        filteredEdges.unpersist()
        
        // Materialize results
        resultVertices.count()
        resultEdges.count()
        
        val result = GraphFrame(resultVertices, resultEdges)
        logInfo(s"k-truss: Final result has ${resultVertices.count()} vertices and ${resultEdges.count()} edges")
        
        return result
      }
    }

    // Should not reach here, but return empty graph as fallback
    val emptyVertices = graph.vertices.filter(lit(false))
    val emptyEdges = graph.edges.filter(lit(false))
    GraphFrame(emptyVertices, emptyEdges)
  }
}
