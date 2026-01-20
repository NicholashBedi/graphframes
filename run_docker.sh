#!/bin/bash
# Run script for GraphFrames Docker development environment
# Usage: ./run_docker.sh [image_tag] [container_name] [-d|--detach] [-k|--keep] [-m|--mount]
#   image_tag: Optional, defaults to 'graphframes_app'
#   container_name: Optional, defaults to image_tag value
#   -d|--detach: Run container in background
#   -k|--keep: Keep container after exit (default is to remove with --rm)
#   -m|--mount: Mount current directory to /app (enables live code editing)

IMAGE_TAG="${1:-graphframes_app}"
CONTAINER_NAME="${2:-$IMAGE_TAG}"
shift 2 2>/dev/null || shift 2>/dev/null || true

DETACH=""
RM_FLAG="--rm"
MOUNT_FLAG=""

for arg in "$@"; do
    case "$arg" in
        -d|--detach) DETACH="-d" ;;
        -k|--keep) RM_FLAG="" ;;
        -m|--mount) MOUNT_FLAG="-v $(pwd):/app" ;;
    esac
done

echo "Running Docker container: $CONTAINER_NAME (image: $IMAGE_TAG)"
if [ -n "$MOUNT_FLAG" ]; then
    echo "Mounting current directory to /app (live code editing enabled)"
fi

docker run $DETACH -it $RM_FLAG $MOUNT_FLAG --name "$CONTAINER_NAME" "$IMAGE_TAG"
