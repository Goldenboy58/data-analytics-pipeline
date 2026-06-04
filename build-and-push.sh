#!/bin/bash
set -e

echo "Building images..."
docker build -t hushtech1/producer:latest ./producer
docker build -t hushtech1/processor:latest ./spark-processor

echo "Pushing images..."
docker push hushtech1/producer:latest
docker push hushtech1/processor:latest

echo "All images built and pushed successfully!"
