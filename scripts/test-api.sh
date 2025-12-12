#!/bin/bash

# Test script for Breaking News API
# Run this after docker-compose up

API_URL="http://localhost:8080"

echo "=========================================="
echo "Breaking News API Test Script"
echo "=========================================="
echo ""

# Health check
echo "1. Health Check"
echo "----------------"
curl -s "$API_URL/health" | python3 -m json.tool
echo ""

# Stats
echo "2. Service Stats"
echo "-----------------"
curl -s "$API_URL/stats" | python3 -m json.tool
echo ""

# Get breaking news
echo "3. Get Breaking News (limit 5)"
echo "-------------------------------"
curl -s "$API_URL/breaking-news?limit=5" | python3 -m json.tool
echo ""

# Search example
echo "4. Search for 'war'"
echo "--------------------"
curl -s "$API_URL/breaking-news/search/war?limit=3" | python3 -m json.tool
echo ""

echo "=========================================="
echo "Test complete!"
echo "=========================================="
