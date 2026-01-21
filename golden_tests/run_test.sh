#!/bin/bash
# Run K-Truss tests for GraphFrames
# Returns 0 if all tests pass, non-zero if any fail

set -e

# Get the directory where this script is located
SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
PROJECT_ROOT="$(cd "$SCRIPT_DIR/.." && pwd)"

# Change to project root directory
cd "$PROJECT_ROOT"

# Check if the test file exists in golden_tests
if [ ! -f "$SCRIPT_DIR/KTrussSuite.scala" ]; then
    echo "ERROR: KTrussSuite.scala not found in golden_tests/"
    exit 1
fi

# Create the test directory structure in core/src/test/scala if needed
TEST_DIR="$PROJECT_ROOT/core/src/test/scala/org/graphframes/lib"
mkdir -p "$TEST_DIR"

# Copy the test file to the proper location
cp "$SCRIPT_DIR/KTrussSuite.scala" "$TEST_DIR/KTrussSuite.scala"

echo "===== Running K-Truss Tests ====="
echo "Test file: $TEST_DIR/KTrussSuite.scala"

# Run the specific test suite using sbt
# The --no-color flag ensures cleaner output
# testOnly runs only the specified test class
./build/sbt "core/testOnly org.graphframes.lib.KTrussSuite" --no-color

# Capture the exit code
EXIT_CODE=$?

# Clean up - remove the copied test file
rm -f "$TEST_DIR/KTrussSuite.scala"

echo ""
if [ $EXIT_CODE -eq 0 ]; then
    echo "===== All K-Truss tests passed! ====="
else
    echo "===== Some K-Truss tests failed! ====="
fi

exit $EXIT_CODE
