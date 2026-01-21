# K-Truss Algorithm Implementation

This document describes the k-truss subgraph algorithm implementation for GraphFrames.

## Overview

A k-truss subgraph is the maximal subgraph in which every edge participates in at least k-2 triangles within that subgraph.

## Implementation Details

### Algorithm Components

1. **KTruss.scala** - Main algorithm implementation in `core/src/main/scala/org/graphframes/lib/KTruss.scala`
   - Iterative algorithm that removes edges with insufficient triangle support
   - Deterministic and reproducible
   - Handles edge cases: self-loops, empty graphs, graphs with no trusses

2. **GraphFrame Integration** - Added `kTruss(k: Int)` method to GraphFrame class
   - Located in `core/src/main/scala/org/graphframes/GraphFrame.scala`
   - Provides easy access to the algorithm

3. **Test Suite** - Comprehensive tests in `core/src/test/scala/org/graphframes/lib/KTrussSuite.scala`
   - Tests various graph structures and edge cases
   - Verifies attribute preservation
   - Tests parameter validation

### Usage Example

```scala
import org.graphframes.GraphFrame

// Create a graph
val vertices = spark.createDataFrame(Seq(
  (0L, "Alice"),
  (1L, "Bob"),
  (2L, "Charlie"),
  (3L, "Diana")
)).toDF("id", "name")

val edges = spark.createDataFrame(Seq(
  (0L, 1L), (1L, 0L),
  (0L, 2L), (2L, 0L),
  (0L, 3L), (3L, 0L),
  (1L, 2L), (2L, 1L),
  (1L, 3L), (3L, 1L),
  (2L, 3L), (3L, 2L)
)).toDF("src", "dst")

val g = GraphFrame(vertices, edges)

// Find the 4-truss subgraph
val kTrussResult = g.kTruss(4).run()

// Display results
kTrussResult.vertices.show()
kTrussResult.edges.show()
```

### Algorithm Characteristics

- **Deterministic**: Always produces the same output for the same input
- **No side effects**: No file creation, no mutable global state
- **Handles edge cases**:
  - Self-loops (automatically removed)
  - Empty graphs (returns empty graph)
  - Graphs with no k-truss (returns empty graph)
- **Preserves attributes**: Original vertex and edge attributes are maintained
- **Uses GraphFrames primitives**: Built using aggregateMessages and standard DataFrame operations

### Key Features

1. **Edge Treatment**: Edges are treated as undirected internally for triangle counting
2. **Iterative Refinement**: Edges are iteratively removed until convergence
3. **Triangle Counting**: Uses neighbor set intersections to count triangles per edge
4. **Attribute Preservation**: Final result includes original vertex and edge attributes

### Algorithm Steps

1. Prepare graph by removing self-loops and normalizing edges
2. Count triangles each edge participates in
3. Remove edges with < k-2 triangles
4. Repeat steps 2-3 until no more edges are removed (convergence)
5. Return GraphFrame with original attributes for remaining vertices/edges

### Parameter Constraints

- `k >= 3`: The minimum valid value for k-truss
- For k=3: Each edge must participate in at least 1 triangle
- For k=4: Each edge must participate in at least 2 triangles
- And so on...

### Test Coverage

The test suite covers:
- Single triangles (3-truss)
- Complete graphs K4, K5 (various k values)
- Graphs with pendant edges
- Graphs with multiple components
- Empty graphs and graphs with no triangles
- Self-loops handling
- Attribute preservation (vertices and edges)
- Parameter validation (k must be >= 3)
- Directed vs undirected edge treatment

## Running Tests

```bash
sbt "core/testOnly org.graphframes.lib.KTrussSuite"
```

## References

- Cohen, J. (2008). "Trusses: Cohesive subgraphs for social network analysis"
- Wang, J., & Cheng, J. (2012). "Truss decomposition in massive networks"
