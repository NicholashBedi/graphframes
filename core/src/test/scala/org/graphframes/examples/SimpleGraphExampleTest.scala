/*
 * Simple GraphFrames Example Test
 * 
 * This test demonstrates that the GraphFrames setup is working correctly.
 * Run with: sbt "core/testOnly org.graphframes.examples.SimpleGraphExampleTest"
 */

package org.graphframes.examples

import org.graphframes.{GraphFrame, GraphFrameTestSparkContext, SparkFunSuite}

class SimpleGraphExampleTest extends SparkFunSuite with GraphFrameTestSparkContext {

  test("GraphFrames setup verification - basic graph operations") {
    val localSpark = spark
    import localSpark.implicits._

    println("\n" + "=" * 60)
    println("GraphFrames Setup Verification")
    println("=" * 60)

    // Create vertices DataFrame
    val vertices = Seq(
      (1L, "Alice", 30),
      (2L, "Bob", 25),
      (3L, "Charlie", 35),
      (4L, "Diana", 28)
    ).toDF("id", "name", "age")

    // Create edges DataFrame
    val edges = Seq(
      (1L, 2L, "friend"),
      (2L, 1L, "friend"),
      (2L, 3L, "colleague"),
      (3L, 4L, "friend"),
      (4L, 1L, "colleague")
    ).toDF("src", "dst", "relationship")

    // Create GraphFrame
    val g = GraphFrame(vertices, edges)

    // Verify vertices count
    assert(g.vertices.count() === 4L, "Should have 4 vertices")
    
    // Verify edges count
    assert(g.edges.count() === 5L, "Should have 5 edges")

    println("\n--- Vertices ---")
    g.vertices.show()

    println("--- Edges ---")
    g.edges.show()

    println("--- In-Degrees ---")
    val inDeg = g.inDegrees
    inDeg.show()
    assert(inDeg.count() === 4L, "All vertices should have in-degrees")

    println("--- Out-Degrees ---")
    val outDeg = g.outDegrees
    outDeg.show()
    assert(outDeg.count() === 4L, "All vertices should have out-degrees")

    println("--- Total Degrees ---")
    g.degrees.show()

    println("\n" + "=" * 60)
    println("Basic Graph Operations: PASSED!")
    println("=" * 60 + "\n")
  }

  test("GraphFrames setup verification - motif finding") {
    val localSpark = spark
    import localSpark.implicits._

    println("\n" + "=" * 60)
    println("Motif Finding Test")
    println("=" * 60)

    val vertices = Seq(
      (1L, "Alice"),
      (2L, "Bob"),
      (3L, "Charlie")
    ).toDF("id", "name")

    val edges = Seq(
      (1L, 2L, "friend"),
      (2L, 1L, "friend"),
      (2L, 3L, "colleague")
    ).toDF("src", "dst", "relationship")

    val g = GraphFrame(vertices, edges)

    // Find friend relationships
    println("--- Motif Finding: Friend Relationships ---")
    val friendMotifs = g.find("(a)-[e]->(b)")
      .filter("e.relationship = 'friend'")
    
    friendMotifs.show()
    assert(friendMotifs.count() === 2L, "Should find 2 friend relationships")

    // Find mutual friends (bidirectional friend relationships)
    println("--- Motif Finding: Mutual Friends ---")
    val mutualFriends = g.find("(a)-[e1]->(b); (b)-[e2]->(a)")
      .filter("e1.relationship = 'friend' AND e2.relationship = 'friend'")
    
    mutualFriends.show()
    assert(mutualFriends.count() === 2L, "Should find 2 mutual friend paths (a->b and b->a)")

    println("\n" + "=" * 60)
    println("Motif Finding: PASSED!")
    println("=" * 60 + "\n")
  }

  test("GraphFrames setup verification - PageRank") {
    val localSpark = spark
    import localSpark.implicits._

    println("\n" + "=" * 60)
    println("PageRank Test")
    println("=" * 60)

    val vertices = Seq(
      (1L, "Alice"),
      (2L, "Bob"),
      (3L, "Charlie")
    ).toDF("id", "name")

    val edges = Seq(
      (1L, 2L, "follows"),
      (2L, 1L, "follows"),
      (2L, 3L, "follows"),
      (3L, 2L, "follows")
    ).toDF("src", "dst", "relationship")

    val g = GraphFrame(vertices, edges)

    // Run PageRank
    println("--- PageRank Results ---")
    val prResults = g.pageRank.resetProbability(0.15).maxIter(10).run()
    prResults.vertices.select("name", "pagerank").show()

    // Verify PageRank values exist
    val prValues = prResults.vertices.select("pagerank").as[Double].collect()
    assert(prValues.length === 3, "Should have PageRank for all 3 vertices")
    assert(prValues.forall(_ > 0), "All PageRank values should be positive")

    println("\n" + "=" * 60)
    println("PageRank: PASSED!")
    println("=" * 60 + "\n")
  }

  test("GraphFrames setup verification - Connected Components") {
    val localSpark = spark
    import localSpark.implicits._

    println("\n" + "=" * 60)
    println("Connected Components Test")
    println("=" * 60)

    // Create two disconnected components
    val vertices = Seq(
      (1L, "Alice"),
      (2L, "Bob"),
      (3L, "Charlie"),
      (4L, "Diana"),
      (5L, "Eve")
    ).toDF("id", "name")

    val edges = Seq(
      // Component 1: Alice - Bob - Charlie
      (1L, 2L, "friend"),
      (2L, 3L, "friend"),
      // Component 2: Diana - Eve
      (4L, 5L, "friend")
    ).toDF("src", "dst", "relationship")

    val g = GraphFrame(vertices, edges)

    // Run Connected Components
    println("--- Connected Components Results ---")
    val ccResults = g.connectedComponents.run()
    ccResults.select("name", "component").show()

    // Verify there are exactly 2 components
    val numComponents = ccResults.select("component").distinct().count()
    assert(numComponents === 2L, "Should have exactly 2 connected components")

    println("\n" + "=" * 60)
    println("Connected Components: PASSED!")
    println("=" * 60 + "\n")
  }
}
