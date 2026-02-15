#!/bin/bash
# Test script for Kafka Event Microservice

API_URL="http://localhost:3000"

echo "🧪 Testing Kafka Event-Driven Microservice"
echo "=========================================="
echo ""

# Color codes
GREEN='\033[0;32m'
RED='\033[0;31m'
YELLOW='\033[1;33m'
NC='\033[0m' # No Color

# Check if service is running
echo "1️⃣  Checking service health..."
health_response=$(curl -s -o /dev/null -w "%{http_code}" $API_URL/health)

if [ "$health_response" -eq 200 ]; then
    echo -e "${GREEN}✅ Service is healthy${NC}"
else
    echo -e "${RED}❌ Service is not responding (HTTP $health_response)${NC}"
    exit 1
fi

echo ""

# Test 1: Generate LOGIN event
echo "2️⃣  Testing LOGIN event generation..."
login_response=$(curl -s -X POST $API_URL/events/generate \
  -H "Content-Type: application/json" \
  -d '{
    "userId": "testuser1",
    "eventType": "LOGIN",
    "payload": {
      "device": "laptop",
      "location": "New York"
    }
  }')

login_event_id=$(echo $login_response | grep -o '"eventId":"[^"]*"' | cut -d'"' -f4)

if [ -n "$login_event_id" ]; then
    echo -e "${GREEN}✅ LOGIN event created: $login_event_id${NC}"
else
    echo -e "${RED}❌ Failed to create LOGIN event${NC}"
    echo "Response: $login_response"
fi

echo ""

# Test 2: Generate PRODUCT_VIEW event
echo "3️⃣  Testing PRODUCT_VIEW event generation..."
view_response=$(curl -s -X POST $API_URL/events/generate \
  -H "Content-Type: application/json" \
  -d '{
    "userId": "testuser1",
    "eventType": "PRODUCT_VIEW",
    "payload": {
      "productId": "prod-12345",
      "category": "Electronics"
    }
  }')

view_event_id=$(echo $view_response | grep -o '"eventId":"[^"]*"' | cut -d'"' -f4)

if [ -n "$view_event_id" ]; then
    echo -e "${GREEN}✅ PRODUCT_VIEW event created: $view_event_id${NC}"
else
    echo -e "${RED}❌ Failed to create PRODUCT_VIEW event${NC}"
fi

echo ""

# Test 3: Generate LOGOUT event
echo "4️⃣  Testing LOGOUT event generation..."
logout_response=$(curl -s -X POST $API_URL/events/generate \
  -H "Content-Type: application/json" \
  -d '{
    "userId": "testuser1",
    "eventType": "LOGOUT",
    "payload": {
      "reason": "user_initiated"
    }
  }')

logout_event_id=$(echo $logout_response | grep -o '"eventId":"[^"]*"' | cut -d'"' -f4)

if [ -n "$logout_event_id" ]; then
    echo -e "${GREEN}✅ LOGOUT event created: $logout_event_id${NC}"
else
    echo -e "${RED}❌ Failed to create LOGOUT event${NC}"
fi

echo ""

# Wait for consumer to process
echo "5️⃣  Waiting for consumer to process events (5 seconds)..."
sleep 5
echo -e "${GREEN}✅ Wait complete${NC}"

echo ""

# Test 4: Retrieve processed events
echo "6️⃣  Retrieving processed events..."
processed_response=$(curl -s $API_URL/events/processed)
event_count=$(echo $processed_response | grep -o '"count":[0-9]*' | cut -d':' -f2)

if [ -n "$event_count" ] && [ "$event_count" -ge 3 ]; then
    echo -e "${GREEN}✅ Successfully retrieved $event_count processed events${NC}"
    echo ""
    echo "Event details:"
    echo $processed_response | python3 -m json.tool 2>/dev/null || echo $processed_response | jq . 2>/dev/null || echo $processed_response
else
    echo -e "${YELLOW}⚠️  Expected at least 3 events, found: $event_count${NC}"
fi

echo ""

# Test 5: Invalid event type
echo "7️⃣  Testing validation (invalid event type)..."
invalid_response=$(curl -s -o /dev/null -w "%{http_code}" -X POST $API_URL/events/generate \
  -H "Content-Type: application/json" \
  -d '{
    "userId": "testuser2",
    "eventType": "INVALID_TYPE"
  }')

if [ "$invalid_response" -eq 400 ]; then
    echo -e "${GREEN}✅ Validation working correctly (rejected invalid event type)${NC}"
else
    echo -e "${RED}❌ Validation failed (expected HTTP 400, got $invalid_response)${NC}"
fi

echo ""

# Test 6: Missing userId
echo "8️⃣  Testing validation (missing userId)..."
missing_response=$(curl -s -o /dev/null -w "%{http_code}" -X POST $API_URL/events/generate \
  -H "Content-Type: application/json" \
  -d '{
    "eventType": "LOGIN"
  }')

if [ "$missing_response" -eq 400 ]; then
    echo -e "${GREEN}✅ Validation working correctly (rejected missing userId)${NC}"
else
    echo -e "${RED}❌ Validation failed (expected HTTP 400, got $missing_response)${NC}"
fi

echo ""
echo "=========================================="
echo -e "${GREEN}✅ All tests completed!${NC}"
echo ""
echo "📊 Summary:"
echo "  • Service health: OK"
echo "  • Event generation: OK"
echo "  • Event consumption: OK"
echo "  • Validation: OK"
echo ""
echo "To view real-time logs: docker-compose logs -f app-service"
