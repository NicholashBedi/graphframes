#!/bin/bash
# Build script for GraphFrames Docker development environment
# Usage: ./build_docker.sh [image_tag] [arch]
#   image_tag: Optional, defaults to 'graphframes_app'
#   arch: Optional, target platform (e.g., linux/amd64, linux/arm64)

IMAGE_TAG="${1:-graphframes_app}"
ARCH="${2:-}"

PLATFORM_FLAG=""
if [ -n "$ARCH" ]; then
    PLATFORM_FLAG="--platform=$ARCH"
fi

echo "Building Docker image: $IMAGE_TAG"
if [ -n "$ARCH" ]; then
    echo "Target platform: $ARCH"
fi

docker build $PLATFORM_FLAG -t "$IMAGE_TAG" .
