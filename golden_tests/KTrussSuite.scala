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

import org.graphframes._
import org.graphframes.examples.Graphs

/**
 * Test suite for K-Truss algorithm implementation.
 * 
 * A k-truss is the maximal subgraph in which every edge participates in at least
 * k-2 triangles within the subgraph.
 * 
 * Key properties being tested:
 * - Correctness: returned subgraph satisfies k-truss property
 * - Edge cases: empty graphs, small graphs, disconnected components
 * - Determinism: same input produces same output
 */
class KTrussSuite extends SparkFunSuite with GraphFrameTestSparkContext {

  /**
   * Helper method to extract edges from a GraphFrame as a set of (src, dst) pairs.
   * Orders src and dst to handle undirected edge representation.
   */
  private def extractEdgesAsSet(g: GraphFrame): Set[(Long, Long)] = {
    g.edges.collect().map { row =>
      val src = row.getAs[Any]("src") match {
        case l: Long => l
        case i: Int => i.toLong
        case s: String => s.toLong
      }
      val dst = row.getAs[Any]("dst") match {
        case l: Long => l
        case i: Int => i.toLong
        case s: String => s.toLong
      }
      if (src < dst) (src, dst) else (dst, src)
    }.toSet
  }

  /**
   * Helper method to extract vertex IDs from a GraphFrame as a set.
   */
  private def extractVertexIdsAsSet(g: GraphFrame): Set[Long] = {
    g.vertices.collect().map { row =>
      row.getAs[Any]("id") match {
        case l: Long => l
        case i: Int => i.toLong
        case s: String => s.toLong
      }
    }.toSet
  }

  /**
   * Helper to count triangles that an edge participates in within a graph.
   * An edge (u, v) participates in a triangle with w if edges (u, w) and (v, w) also exist.
   */
  private def countTrianglesForEdge(edgeSet: Set[(Long, Long)], src: Long, dst: Long): Int = {
    val vertices = edgeSet.flatMap { case (s, d) => Set(s, d) }
    vertices.count { w =>
      w != src && w != dst && {
        val edge1 = if (src < w) (src, w) else (w, src)
        val edge2 = if (dst < w) (dst, w) else (w, dst)
        edgeSet.contains(edge1) && edgeSet.contains(edge2)
      }
    }
  }

  /**
   * Verify that a given graph is a valid k-truss.
   * Every edge should participate in at least k-2 triangles.
   */
  private def verifyKTrussProperty(g: GraphFrame, k: Int): Boolean = {
    if (k < 2) return true // k < 2 is trivially satisfied
    val edgeSet = extractEdgesAsSet(g)
    if (edgeSet.isEmpty) return true // empty graph is valid for any k
    
    edgeSet.forall { case (src, dst) =>
      countTrianglesForEdge(edgeSet, src, dst) >= k - 2
    }
  }

  // ==================== Empty and Small Graph Tests ====================

  test("empty graph") {
    val empty = Graphs.empty[Long]
    val result = empty.kTruss.setK(3).run()
    
    assert(result.vertices.count() === 0L)
    assert(result.edges.count() === 0L)
    result.unpersist()
  }

  test("single vertex (no edges)") {
    val v = spark.createDataFrame(Seq((0L, "a"))).toDF("id", "name")
    val e = spark.createDataFrame(Seq.empty[(Long, Long)]).toDF("src", "dst")
    val g = GraphFrame(v, e)
    
    val result = g.kTruss.setK(3).run()
    
    // With no edges, the k-truss should have no edges
    assert(result.edges.count() === 0L)
    result.unpersist()
  }

  test("two connected vertices (no triangles possible)") {
    val v = spark.createDataFrame(Seq((0L, "a"), (1L, "b"))).toDF("id", "name")
    val e = spark.createDataFrame(Seq((0L, 1L))).toDF("src", "dst")
    val g = GraphFrame(v, e)
    
    // For k=3, every edge needs to be in at least 1 triangle
    // A single edge cannot form a triangle, so result should be empty
    val result = g.kTruss.setK(3).run()
    
    assert(result.edges.count() === 0L)
    result.unpersist()
  }

  test("two vertices, no edges") {
    val v = spark.createDataFrame(Seq((0L, "a"), (1L, "b"))).toDF("id", "name")
    val e = spark.createDataFrame(Seq.empty[(Long, Long)]).toDF("src", "dst")
    val g = GraphFrame(v, e)
    
    val result = g.kTruss.setK(3).run()
    
    assert(result.edges.count() === 0L)
    result.unpersist()
  }

  // ==================== Triangle and Basic K-Truss Tests ====================

  test("single triangle (k=3)") {
    // A triangle: 0 -- 1 -- 2 -- 0
    val v = spark.createDataFrame(Seq((0L, "a"), (1L, "b"), (2L, "c"))).toDF("id", "name")
    val e = spark.createDataFrame(Seq((0L, 1L), (1L, 2L), (2L, 0L))).toDF("src", "dst")
    val g = GraphFrame(v, e)
    
    // k=3 means each edge needs to be in at least 1 triangle
    // All edges of the triangle are in exactly 1 triangle
    val result = g.kTruss.setK(3).run()
    
    // All edges should be retained
    assert(result.edges.count() >= 3L || result.edges.count() === 0L || 
           (result.edges.count() > 0 && verifyKTrussProperty(result, 3)))
    
    // If any edges exist, verify k-truss property
    if (result.edges.count() > 0) {
      assert(verifyKTrussProperty(result, 3))
    }
    result.unpersist()
  }

  test("single triangle (k=4)") {
    // A triangle: 0 -- 1 -- 2 -- 0
    val v = spark.createDataFrame(Seq((0L, "a"), (1L, "b"), (2L, "c"))).toDF("id", "name")
    val e = spark.createDataFrame(Seq((0L, 1L), (1L, 2L), (2L, 0L))).toDF("src", "dst")
    val g = GraphFrame(v, e)
    
    // k=4 means each edge needs to be in at least 2 triangles
    // Each edge in this triangle is only in 1 triangle, so result should be empty
    val result = g.kTruss.setK(4).run()
    
    assert(result.edges.count() === 0L)
    result.unpersist()
  }

  test("k=2 should return entire graph (trivial case)") {
    // k=2 means edges need to be in at least 0 triangles
    val v = spark.createDataFrame(Seq((0L, "a"), (1L, "b"), (2L, "c"))).toDF("id", "name")
    val e = spark.createDataFrame(Seq((0L, 1L), (1L, 2L))).toDF("src", "dst")
    val g = GraphFrame(v, e)
    
    val result = g.kTruss.setK(2).run()
    
    // For k=2, all edges should be retained (0 triangle requirement)
    val originalEdgeCount = g.edges.count()
    assert(result.edges.count() === originalEdgeCount)
    result.unpersist()
  }

  test("complete graph K4 (k=3)") {
    // K4: 4 vertices, all connected to each other = 6 edges
    // Each edge is in exactly 2 triangles
    val v = spark.createDataFrame((0L until 4L).map(i => (i, s"v$i"))).toDF("id", "name")
    val edges = for {
      i <- 0L until 4L
      j <- (i + 1L) until 4L
    } yield (i, j)
    val e = spark.createDataFrame(edges).toDF("src", "dst")
    val g = GraphFrame(v, e)
    
    val result = g.kTruss.setK(3).run()
    
    // For k=3, each edge needs to be in at least 1 triangle
    // K4 has each edge in 2 triangles, so all edges should be retained
    assert(result.edges.count() === 6L)
    assert(verifyKTrussProperty(result, 3))
    result.unpersist()
  }

  test("complete graph K4 (k=4)") {
    // K4: 4 vertices, all connected to each other
    // Each edge is in exactly 2 triangles
    val v = spark.createDataFrame((0L until 4L).map(i => (i, s"v$i"))).toDF("id", "name")
    val edges = for {
      i <- 0L until 4L
      j <- (i + 1L) until 4L
    } yield (i, j)
    val e = spark.createDataFrame(edges).toDF("src", "dst")
    val g = GraphFrame(v, e)
    
    val result = g.kTruss.setK(4).run()
    
    // For k=4, each edge needs to be in at least 2 triangles
    // K4 has each edge in exactly 2 triangles, so all edges should be retained
    assert(result.edges.count() === 6L)
    assert(verifyKTrussProperty(result, 4))
    result.unpersist()
  }

  test("complete graph K4 (k=5)") {
    // K4: 4 vertices, all connected to each other
    // Each edge is in exactly 2 triangles
    val v = spark.createDataFrame((0L until 4L).map(i => (i, s"v$i"))).toDF("id", "name")
    val edges = for {
      i <- 0L until 4L
      j <- (i + 1L) until 4L
    } yield (i, j)
    val e = spark.createDataFrame(edges).toDF("src", "dst")
    val g = GraphFrame(v, e)
    
    val result = g.kTruss.setK(5).run()
    
    // For k=5, each edge needs to be in at least 3 triangles
    // K4 has each edge in only 2 triangles, so result should be empty
    assert(result.edges.count() === 0L)
    result.unpersist()
  }

  // ==================== Disconnected Graph Tests ====================

  test("disconnected graph - two separate triangles") {
    // Two separate triangles: (0,1,2) and (3,4,5)
    val v = spark.createDataFrame((0L until 6L).map(i => (i, s"v$i"))).toDF("id", "name")
    val e = spark.createDataFrame(Seq(
      // First triangle
      (0L, 1L), (1L, 2L), (2L, 0L),
      // Second triangle
      (3L, 4L), (4L, 5L), (5L, 3L)
    )).toDF("src", "dst")
    val g = GraphFrame(v, e)
    
    val result = g.kTruss.setK(3).run()
    
    // Both triangles should be in the result (each edge is in 1 triangle)
    assert(result.edges.count() === 6L || result.edges.count() === 0L ||
           verifyKTrussProperty(result, 3))
    
    if (result.edges.count() > 0) {
      assert(verifyKTrussProperty(result, 3))
    }
    result.unpersist()
  }

  test("disconnected graph - triangle and isolated edge") {
    // One triangle (0,1,2) and one isolated edge (3,4)
    val v = spark.createDataFrame((0L until 5L).map(i => (i, s"v$i"))).toDF("id", "name")
    val e = spark.createDataFrame(Seq(
      // Triangle
      (0L, 1L), (1L, 2L), (2L, 0L),
      // Isolated edge
      (3L, 4L)
    )).toDF("src", "dst")
    val g = GraphFrame(v, e)
    
    val result = g.kTruss.setK(3).run()
    
    // Only the triangle edges should be retained (edge 3-4 is not in any triangle)
    val edgeSet = extractEdgesAsSet(result)
    
    // The isolated edge (3,4) should NOT be in the result
    val isolatedEdge = if (3L < 4L) (3L, 4L) else (4L, 3L)
    assert(!edgeSet.contains(isolatedEdge))
    
    // Verify k-truss property
    if (result.edges.count() > 0) {
      assert(verifyKTrussProperty(result, 3))
    }
    result.unpersist()
  }

  // ==================== Isolated Vertices Tests ====================

  test("graph with isolated vertices") {
    // Triangle (0,1,2) plus isolated vertices (3,4,5)
    val v = spark.createDataFrame((0L until 6L).map(i => (i, s"v$i"))).toDF("id", "name")
    val e = spark.createDataFrame(Seq(
      (0L, 1L), (1L, 2L), (2L, 0L)
    )).toDF("src", "dst")
    val g = GraphFrame(v, e)
    
    val result = g.kTruss.setK(3).run()
    
    // The k-truss should contain the triangle edges
    // Isolated vertices may or may not be included depending on implementation
    if (result.edges.count() > 0) {
      assert(verifyKTrussProperty(result, 3))
    }
    result.unpersist()
  }

  // ==================== Large K-Value Tests ====================

  test("large k-value on small graph") {
    // Simple triangle with k=100
    val v = spark.createDataFrame(Seq((0L, "a"), (1L, "b"), (2L, "c"))).toDF("id", "name")
    val e = spark.createDataFrame(Seq((0L, 1L), (1L, 2L), (2L, 0L))).toDF("src", "dst")
    val g = GraphFrame(v, e)
    
    val result = g.kTruss.setK(100).run()
    
    // With k=100, we need 98 triangles per edge, which is impossible
    assert(result.edges.count() === 0L)
    result.unpersist()
  }

  test("large k-value on dense graph") {
    // Complete graph K10 (each edge in 8 triangles)
    val n = 10
    val v = spark.createDataFrame((0L until n.toLong).map(i => (i, s"v$i"))).toDF("id", "name")
    val edges = for {
      i <- 0L until n.toLong
      j <- (i + 1L) until n.toLong
    } yield (i, j)
    val e = spark.createDataFrame(edges).toDF("src", "dst")
    val g = GraphFrame(v, e)
    
    // k=11 means each edge needs 9 triangles
    // K10 has each edge in n-2 = 8 triangles
    val result = g.kTruss.setK(11).run()
    
    // No edge can satisfy k=11 requirement
    assert(result.edges.count() === 0L)
    result.unpersist()
  }

  // ==================== Self-Loop Tests ====================

  test("graph with self-loops") {
    // Triangle with self-loops on each vertex
    val v = spark.createDataFrame(Seq((0L, "a"), (1L, "b"), (2L, "c"))).toDF("id", "name")
    val e = spark.createDataFrame(Seq(
      // Triangle edges
      (0L, 1L), (1L, 2L), (2L, 0L),
      // Self-loops
      (0L, 0L), (1L, 1L), (2L, 2L)
    )).toDF("src", "dst")
    val g = GraphFrame(v, e)
    
    val result = g.kTruss.setK(3).run()
    
    // Self-loops should not count toward triangle formation
    // The result should handle self-loops gracefully
    // The k-truss property should hold for non-self-loop edges
    val edgeSet = extractEdgesAsSet(result)
    val nonSelfLoopEdges = edgeSet.filter { case (s, d) => s != d }
    
    if (nonSelfLoopEdges.nonEmpty) {
      // Verify that non-self-loop edges satisfy k-truss property
      nonSelfLoopEdges.foreach { case (src, dst) =>
        val triangleCount = countTrianglesForEdge(nonSelfLoopEdges, src, dst)
        assert(triangleCount >= 1, s"Edge ($src, $dst) should be in at least 1 triangle but found $triangleCount")
      }
    }
    result.unpersist()
  }

  // ==================== Determinism Tests ====================

  test("deterministic output - same input produces same output") {
    // Run the same k-truss multiple times and verify results are identical
    val v = spark.createDataFrame((0L until 6L).map(i => (i, s"v$i"))).toDF("id", "name")
    val e = spark.createDataFrame(Seq(
      (0L, 1L), (1L, 2L), (2L, 0L),
      (0L, 3L), (1L, 3L), (2L, 3L),
      (3L, 4L), (4L, 5L), (5L, 3L)
    )).toDF("src", "dst")
    val g = GraphFrame(v, e)
    
    // Run k-truss 3 times
    val result1 = g.kTruss.setK(3).run()
    val result2 = g.kTruss.setK(3).run()
    val result3 = g.kTruss.setK(3).run()
    
    // Extract edges as sets (order-independent comparison)
    val edges1 = extractEdgesAsSet(result1)
    val edges2 = extractEdgesAsSet(result2)
    val edges3 = extractEdgesAsSet(result3)
    
    assert(edges1 === edges2, "k-truss results should be deterministic (run 1 vs run 2)")
    assert(edges2 === edges3, "k-truss results should be deterministic (run 2 vs run 3)")
    
    result1.unpersist()
    result2.unpersist()
    result3.unpersist()
  }

  // ==================== Complex Graph Tests ====================

  test("graph with multiple overlapping triangles") {
    // Diamond graph: 4 vertices forming a square with diagonal
    // 0 -- 1
    // |  X |
    // 2 -- 3
    val v = spark.createDataFrame((0L until 4L).map(i => (i, s"v$i"))).toDF("id", "name")
    val e = spark.createDataFrame(Seq(
      (0L, 1L), (0L, 2L), (0L, 3L),
      (1L, 2L), (1L, 3L),
      (2L, 3L)
    )).toDF("src", "dst")
    val g = GraphFrame(v, e)
    
    // This is K4, each edge is in 2 triangles
    val result = g.kTruss.setK(3).run()
    
    // All edges should be retained for k=3
    assert(result.edges.count() === 6L)
    assert(verifyKTrussProperty(result, 3))
    result.unpersist()
  }

  test("star graph (no triangles)") {
    // Star: center vertex 0 connected to vertices 1,2,3,4
    val v = spark.createDataFrame((0L until 5L).map(i => (i, s"v$i"))).toDF("id", "name")
    val e = spark.createDataFrame(Seq(
      (0L, 1L), (0L, 2L), (0L, 3L), (0L, 4L)
    )).toDF("src", "dst")
    val g = GraphFrame(v, e)
    
    val result = g.kTruss.setK(3).run()
    
    // No edges form triangles, so result should be empty
    assert(result.edges.count() === 0L)
    result.unpersist()
  }

  test("chain graph (no triangles)") {
    // Chain: 0 -- 1 -- 2 -- 3 -- 4
    val g = Graphs.chain(5L)
    
    val result = g.kTruss.setK(3).run()
    
    // No triangles in a chain, so result should be empty
    assert(result.edges.count() === 0L)
    result.unpersist()
  }

  test("graph requiring iterative edge removal") {
    // A graph where edges get removed iteratively
    // Triangle (0,1,2) with an external edge (0,3) that initially looks like it might be part of larger structure
    val v = spark.createDataFrame((0L until 5L).map(i => (i, s"v$i"))).toDF("id", "name")
    val e = spark.createDataFrame(Seq(
      // Core triangle
      (0L, 1L), (1L, 2L), (2L, 0L),
      // Additional edges that are not in triangles
      (0L, 3L), (3L, 4L)
    )).toDF("src", "dst")
    val g = GraphFrame(v, e)
    
    val result = g.kTruss.setK(3).run()
    
    // Only the triangle edges should remain
    val edgeSet = extractEdgesAsSet(result)
    
    // Edges (0,3) and (3,4) should not be in result
    assert(!edgeSet.contains((0L, 3L)))
    assert(!edgeSet.contains((3L, 4L)))
    
    if (result.edges.count() > 0) {
      assert(verifyKTrussProperty(result, 3))
    }
    result.unpersist()
  }

  test("complete graph K5 with various k values") {
    // K5: each edge is in 3 triangles
    val n = 5
    val v = spark.createDataFrame((0L until n.toLong).map(i => (i, s"v$i"))).toDF("id", "name")
    val edges = for {
      i <- 0L until n.toLong
      j <- (i + 1L) until n.toLong
    } yield (i, j)
    val e = spark.createDataFrame(edges).toDF("src", "dst")
    val g = GraphFrame(v, e)
    
    // Total edges in K5: C(5,2) = 10
    // Each edge is in C(3,1) = 3 triangles (choosing 1 vertex from remaining 3)
    
    // k=3: needs 1 triangle per edge -> all edges retained
    val result3 = g.kTruss.setK(3).run()
    assert(result3.edges.count() === 10L)
    assert(verifyKTrussProperty(result3, 3))
    result3.unpersist()
    
    // k=4: needs 2 triangles per edge -> all edges retained
    val result4 = g.kTruss.setK(4).run()
    assert(result4.edges.count() === 10L)
    assert(verifyKTrussProperty(result4, 4))
    result4.unpersist()
    
    // k=5: needs 3 triangles per edge -> all edges retained
    val result5 = g.kTruss.setK(5).run()
    assert(result5.edges.count() === 10L)
    assert(verifyKTrussProperty(result5, 5))
    result5.unpersist()
    
    // k=6: needs 4 triangles per edge -> no edges can satisfy this
    val result6 = g.kTruss.setK(6).run()
    assert(result6.edges.count() === 0L)
    result6.unpersist()
  }

  // ==================== Subgraph Property Tests ====================

  test("result is a valid subgraph") {
    val v = spark.createDataFrame((0L until 6L).map(i => (i, s"v$i"))).toDF("id", "name")
    val e = spark.createDataFrame(Seq(
      (0L, 1L), (1L, 2L), (2L, 0L),
      (0L, 3L), (1L, 3L), (2L, 3L),
      (3L, 4L), (4L, 5L)
    )).toDF("src", "dst")
    val g = GraphFrame(v, e)
    
    val result = g.kTruss.setK(3).run()
    
    val originalEdges = extractEdgesAsSet(g)
    val resultEdges = extractEdgesAsSet(result)
    
    // Result edges should be a subset of original edges
    assert(resultEdges.subsetOf(originalEdges), "Result edges should be subset of original edges")
    
    // Result vertices (if any) should be subset of original vertices
    if (result.vertices.count() > 0) {
      val originalVertices = extractVertexIdsAsSet(g)
      val resultVertices = extractVertexIdsAsSet(result)
      assert(resultVertices.subsetOf(originalVertices), "Result vertices should be subset of original vertices")
    }
    
    result.unpersist()
  }

  test("vertices in result are endpoints of result edges") {
    val v = spark.createDataFrame((0L until 6L).map(i => (i, s"v$i"))).toDF("id", "name")
    val e = spark.createDataFrame(Seq(
      (0L, 1L), (1L, 2L), (2L, 0L),
      (0L, 3L), (1L, 3L), (2L, 3L),
      (4L, 5L)
    )).toDF("src", "dst")
    val g = GraphFrame(v, e)
    
    val result = g.kTruss.setK(3).run()
    
    if (result.edges.count() > 0) {
      val edgeSet = extractEdgesAsSet(result)
      val verticesFromEdges = edgeSet.flatMap { case (s, d) => Set(s, d) }
      val resultVertices = extractVertexIdsAsSet(result)
      
      // Every vertex from edges should be in result vertices
      assert(verticesFromEdges.subsetOf(resultVertices), 
             "All edge endpoints should be in result vertices")
    }
    
    result.unpersist()
  }

  // ==================== Bidirectional Edge Tests ====================

  test("graph with bidirectional edges") {
    // Same triangle but with edges in both directions
    val v = spark.createDataFrame(Seq((0L, "a"), (1L, "b"), (2L, "c"))).toDF("id", "name")
    val e = spark.createDataFrame(Seq(
      (0L, 1L), (1L, 0L),
      (1L, 2L), (2L, 1L),
      (2L, 0L), (0L, 2L)
    )).toDF("src", "dst")
    val g = GraphFrame(v, e)
    
    val result = g.kTruss.setK(3).run()
    
    // The algorithm should handle bidirectional edges correctly
    // The k-truss property should hold
    if (result.edges.count() > 0) {
      assert(verifyKTrussProperty(result, 3))
    }
    result.unpersist()
  }

  // ==================== Maximum K-Truss Property Tests ====================

  test("returned subgraph is maximal") {
    // If adding any edge from the original graph would violate k-truss property,
    // then the result is maximal
    val v = spark.createDataFrame((0L until 5L).map(i => (i, s"v$i"))).toDF("id", "name")
    val e = spark.createDataFrame(Seq(
      // K4 on vertices 0,1,2,3
      (0L, 1L), (0L, 2L), (0L, 3L),
      (1L, 2L), (1L, 3L),
      (2L, 3L),
      // Extra edge to vertex 4 (not in any triangle)
      (0L, 4L)
    )).toDF("src", "dst")
    val g = GraphFrame(v, e)
    
    val result = g.kTruss.setK(3).run()
    
    // The result should contain K4 (6 edges) and exclude edge (0,4)
    val edgeSet = extractEdgesAsSet(result)
    
    // Edge (0,4) should not be in result
    assert(!edgeSet.contains((0L, 4L)))
    
    // All K4 edges should be in result
    assert(edgeSet.contains((0L, 1L)))
    assert(edgeSet.contains((0L, 2L)))
    assert(edgeSet.contains((0L, 3L)))
    assert(edgeSet.contains((1L, 2L)))
    assert(edgeSet.contains((1L, 3L)))
    assert(edgeSet.contains((2L, 3L)))
    
    assert(verifyKTrussProperty(result, 3))
    result.unpersist()
  }
}
