# Kafka Event-Driven Microservice

A production-ready event-driven microservice built with **Node.js**, **Express**, and **Apache Kafka**. This service acts as both a Kafka producer and consumer, demonstrating core concepts of event-driven architecture including event publishing, consumption, idempotency, and error handling.

## 🎯 Project Overview

This microservice implements a complete event-driven architecture pattern where:
- **Producer**: Accepts HTTP requests and publishes events to Kafka
- **Consumer**: Subscribes to Kafka topics and processes events with idempotency guarantees
- **API**: RESTful endpoints for event generation and querying processed events
- **Storage**: In-memory event store with duplicate detection

## 🏗️ Architecture

```
┌─────────────┐         ┌──────────────┐         ┌─────────────┐
│   Client    │────────▶│   Express    │────────▶│    Kafka    │
│             │  HTTP   │   API        │  Pub    │   Broker    │
└─────────────┘         └──────────────┘         └─────────────┘
                              │                         │
                              │                         │ Sub
                              │                         │
                              │                    ┌────▼─────┐
                              │                    │  Kafka   │
                              │                    │ Consumer │
                              │                    └────┬─────┘
                              │                         │
                              │                         ▼
                              │                  ┌────────────┐
                              └─────────────────▶│  In-Memory │
                                       Query     │Event Store │
                                                 └────────────┘
```

### Key Components

1. **Kafka Producer** (`src/kafka/producer.js`)
   - Publishes UserEvents to Kafka topics
   - Handles retries and connection failures
   - Partitioning by userId for ordered processing

2. **Kafka Consumer** (`src/kafka/consumer.js`)
   - Subscribes to user-activity-events topic
   - Consumer group: `user-activity-consumer-group`
   - Implements idempotency using eventId
   - Graceful error handling for malformed messages

3. **Event Store** (`src/store/eventStore.js`)
   - Singleton in-memory storage
   - O(1) duplicate detection using Set
   - Thread-safe event storage

4. **REST API** (`src/routes/eventRoutes.js`)
   - `POST /events/generate` - Generate and publish events
   - `GET /events/processed` - Query processed events
   - `GET /health` - Health check endpoint

## 🚀 Quick Start

### Prerequisites

- Docker & Docker Compose
- Node.js 18+ (for local development)
- Git

### 1. Clone the Repository

```bash
git clone <your-repo-url>
cd kafka-event-microservice
```

### 2. Environment Setup

```bash
cp .env.example .env
```

### 3. Start All Services

```bash
docker-compose up --build
```

This command will:
- Start Zookeeper on port `2181`
- Start Kafka broker on ports `9092` (internal) and `9093` (external)
- Build and start the application service on port `3000`
- Wait for health checks to pass

**Expected Output:**
```
✅ Kafka Producer connected successfully
✅ Kafka Consumer connected successfully
✅ Subscribed to topic: user-activity-events
✅ Kafka Consumer started and listening for messages...
🚀 Server running on port 3000
```

### 4. Verify Services

```bash
# Check health
curl http://localhost:3000/health

# Should return:
# {"status":"healthy","service":"kafka-event-microservice","timestamp":"..."}
```

## 📡 API Documentation

### Base URL
```
http://localhost:3000
```

### Endpoints

#### 1. Generate Event

**POST** `/events/generate`

Generates a new UserEvent and publishes it to Kafka.

**Request Body:**
```json
{
  "userId": "user123",
  "eventType": "LOGIN",
  "payload": {
    "device": "mobile",
    "ipAddress": "192.168.1.1"
  }
}
```

**Valid Event Types:**
- `LOGIN` - User login event
- `LOGOUT` - User logout event
- `PRODUCT_VIEW` - Product view event

**Response (201 Created):**
```json
{
  "message": "Event generated and published successfully",
  "eventId": "550e8400-e29b-41d4-a716-446655440000",
  "userId": "user123",
  "eventType": "LOGIN",
  "timestamp": "2026-02-13T10:30:00.000Z"
}
```

**Error Responses:**

```json
// 400 Bad Request - Missing userId
{
  "error": "Validation failed",
  "details": ["userId is required and must be a non-empty string"]
}

// 400 Bad Request - Invalid eventType
{
  "error": "Validation failed",
  "details": ["eventType must be one of: LOGIN, LOGOUT, PRODUCT_VIEW"]
}

// 500 Internal Server Error
{
  "error": "Failed to generate event",
  "message": "Kafka connection error"
}
```

**Example:**
```bash
curl -X POST http://localhost:3000/events/generate \
  -H "Content-Type: application/json" \
  -d '{
    "userId": "user123",
    "eventType": "LOGIN",
    "payload": {"device": "mobile"}
  }'
```

#### 2. Get Processed Events

**GET** `/events/processed`

Retrieves all events that have been processed by the Kafka consumer.

**Response (200 OK):**
```json
{
  "count": 2,
  "events": [
    {
      "eventId": "550e8400-e29b-41d4-a716-446655440000",
      "userId": "user123",
      "eventType": "LOGIN",
      "timestamp": "2026-02-13T10:30:00.000Z",
      "payload": {"device": "mobile"}
    },
    {
      "eventId": "660e8400-e29b-41d4-a716-446655440001",
      "userId": "user456",
      "eventType": "PRODUCT_VIEW",
      "timestamp": "2026-02-13T10:31:00.000Z",
      "payload": {"productId": "prod-789"}
    }
  ]
}
```

**Example:**
```bash
curl http://localhost:3000/events/processed
```

#### 3. Health Check

**GET** `/health`

Returns service health status.

**Response (200 OK):**
```json
{
  "status": "healthy",
  "service": "kafka-event-microservice",
  "timestamp": "2026-02-13T10:30:00.000Z"
}
```

## 🧪 Testing

The project includes comprehensive unit and integration tests.

### Run All Tests

```bash
# Inside Docker container
docker-compose exec app-service npm test

# Or locally (requires Kafka running)
npm test
```

### Run Unit Tests Only

```bash
docker-compose exec app-service npm run test:unit
```

**Unit tests cover:**
- Event validation logic
- Event creation and formatting
- In-memory store operations
- Idempotency checks
- API route handlers (mocked Kafka)

### Run Integration Tests

```bash
docker-compose exec app-service npm run test:integration
```

**Integration tests verify:**
- End-to-end event flow (POST → Kafka → Consumer → GET)
- Multiple concurrent events
- Idempotency with duplicate messages
- All event types processing
- Error handling and validation

### Test Coverage

```bash
docker-compose exec app-service npm test -- --coverage
```

Expected coverage: **>80%** for all components.

## 🔧 Configuration

All configurations are managed via environment variables.

### Environment Variables

| Variable | Default | Description |
|----------|---------|-------------|
| `NODE_ENV` | `production` | Node environment |
| `PORT` | `3000` | Application port |
| `KAFKA_BROKER` | `kafka:9092` | Kafka broker address |
| `KAFKA_TOPIC` | `user-activity-events` | Kafka topic name |
| `KAFKA_CONSUMER_GROUP` | `user-activity-consumer-group` | Consumer group ID |
| `KAFKA_CLIENT_ID` | `event-microservice` | Kafka client identifier |
| `KAFKA_PRODUCER_RETRY_TIMEOUT` | `30000` | Producer retry timeout (ms) |
| `KAFKA_PRODUCER_MAX_RETRIES` | `5` | Max producer retries |
| `KAFKA_CONSUMER_SESSION_TIMEOUT` | `30000` | Consumer session timeout |
| `KAFKA_CONSUMER_HEARTBEAT_INTERVAL` | `3000` | Consumer heartbeat interval |

### Local Development

For local development outside Docker:

```bash
# Copy environment file
cp .env.example .env

# Edit .env to point to localhost
# KAFKA_BROKER=localhost:9093

# Start Kafka only with Docker
docker-compose up zookeeper kafka

# Run application locally
npm install
npm run dev
```

## 📊 Event Schema

### UserEvent Structure

```typescript
{
  eventId: string;      // UUID - Unique identifier (generated)
  userId: string;        // User identifier
  eventType: string;     // One of: LOGIN, LOGOUT, PRODUCT_VIEW
  timestamp: string;     // ISO 8601 timestamp (generated)
  payload: object;       // Additional event data (optional)
}
```

**Example:**
```json
{
  "eventId": "550e8400-e29b-41d4-a716-446655440000",
  "userId": "user123",
  "eventType": "LOGIN",
  "timestamp": "2026-02-13T10:30:00.000Z",
  "payload": {
    "device": "mobile",
    "location": "New York",
    "ipAddress": "192.168.1.1"
  }
}
```

## 🛡️ Error Handling

### Producer Error Handling
- **Transient Errors**: Automatic retry with exponential backoff
- **Connection Failures**: Logged with error details
- **Timeout**: Configurable retry timeout (default 30s)

### Consumer Error Handling
- **Malformed Messages**: Logged but doesn't crash consumer
- **Processing Errors**: Graceful handling, event skipped
- **Duplicate Detection**: Events with same eventId processed once
- **Connection Loss**: Automatic reconnection with offset management

### API Error Responses
- `400 Bad Request`: Validation errors
- `500 Internal Server Error`: System errors (Kafka, processing)
- Detailed error messages in response body

## 🔍 Monitoring & Debugging

### View Application Logs

```bash
# All services
docker-compose logs -f

# Application only
docker-compose logs -f app-service

# Kafka only
docker-compose logs -f kafka
```

### Event Processing Logs

When events are processed, you'll see:
```
✅ Event published: 550e8400-... | Type: LOGIN | User: user123
📩 Event received: 550e8400-... | Type: LOGIN | User: user123
✅ Event processed and stored: 550e8400-...
```

For duplicate events:
```
⚠️ Duplicate event detected (skipped): 550e8400-...
```

### Kafka Topic Information

```bash
# List topics
docker-compose exec kafka kafka-topics --list --bootstrap-server localhost:9092

# Describe topic
docker-compose exec kafka kafka-topics --describe --topic user-activity-events --bootstrap-server localhost:9092

# View messages
docker-compose exec kafka kafka-console-consumer \
  --bootstrap-server localhost:9092 \
  --topic user-activity-events \
  --from-beginning
```

## 🏃 Usage Examples

### Example 1: User Login

```bash
curl -X POST http://localhost:3000/events/generate \
  -H "Content-Type: application/json" \
  -d '{
    "userId": "alice",
    "eventType": "LOGIN",
    "payload": {
      "device": "iPhone 14",
      "location": "San Francisco"
    }
  }'
```

### Example 2: Product View

```bash
curl -X POST http://localhost:3000/events/generate \
  -H "Content-Type: application/json" \
  -d '{
    "userId": "bob",
    "eventType": "PRODUCT_VIEW",
    "payload": {
      "productId": "prod-12345",
      "category": "Electronics"
    }
  }'
```

### Example 3: Verify Processing

```bash
# Wait 2-3 seconds for consumer to process
sleep 3

# Check processed events
curl http://localhost:3000/events/processed | jq '.events'
```

### Example 4: Test Idempotency

```python
# Python script to test duplicate handling
import requests
import time

event = {
    "userId": "testuser",
    "eventType": "LOGIN",
    "payload": {"test": "idempotency"}
}

# Send same event twice
r1 = requests.post("http://localhost:3000/events/generate", json=event)
r2 = requests.post("http://localhost:3000/events/generate", json=event)

time.sleep(3)

# Should show 2 different events (different eventIds)
processed = requests.get("http://localhost:3000/events/processed").json()
print(f"Total events: {processed['count']}")
```

## 🚦 Stopping Services

```bash
# Stop all services
docker-compose down

# Stop and remove volumes
docker-compose down -v

# Stop but keep data
docker-compose stop
```

## 📝 Project Structure

```
kafka-event-microservice/
├── src/
│   ├── server.js                 # Main application entry
│   ├── kafka/
│   │   ├── producer.js           # Kafka producer client
│   │   └── consumer.js           # Kafka consumer client
│   ├── routes/
│   │   └── eventRoutes.js        # API route handlers
│   ├── store/
│   │   └── eventStore.js         # In-memory event storage
│   └── utils/
│       └── eventValidator.js     # Event validation logic
├── tests/
│   ├── unit/                     # Unit tests
│   │   ├── eventValidator.test.js
│   │   ├── eventStore.test.js
│   │   └── eventRoutes.test.js
│   └── integration/              # Integration tests
│       └── eventFlow.test.js
├── docker-compose.yml            # Docker orchestration
├── Dockerfile                    # Application container
├── package.json                  # Dependencies
├── jest.config.js               # Test configuration
├── .env.example                 # Environment template
└── README.md                    # This file
```

## 🎯 Design Decisions

### 1. **In-Memory Storage**
- **Why**: Focus on Kafka and event processing, not database integration
- **Production**: Replace with PostgreSQL/MongoDB for persistence
- **Benefit**: Simplified setup, faster testing

### 2. **Idempotency Using eventId**
- **Implementation**: Set-based duplicate detection
- **Complexity**: O(1) lookup time
- **Trade-off**: Memory usage grows with event count

### 3. **Consumer Group Strategy**
- **Single consumer group**: Ensures event ordering per partition
- **Partitioning**: By userId for ordered user events
- **Scaling**: Add multiple service instances for parallel processing

### 4. **Error Handling Philosophy**
- **Producer**: Retry transient errors, fail fast on validation
- **Consumer**: Never crash the consumer, log and continue
- **API**: Clear error messages with appropriate HTTP codes

### 5. **Event Schema Design**
- **Immutable**: Events are facts, never modified
- **Self-contained**: All data needed for processing included
- **Versioning**: Can add fields without breaking consumers

## 🔐 Production Considerations

For production deployment, consider:

1. **Security**
   - Enable Kafka SSL/SASL authentication
   - Use environment secrets management (HashiCorp Vault, AWS Secrets Manager)
   - Implement API authentication/authorization

2. **Persistence**
   - Replace in-memory store with database
   - Implement proper offset management
   - Add event replay capabilities

3. **Monitoring**
   - Add Prometheus metrics
   - Implement distributed tracing (Jaeger/Zipkin)
   - Set up health check dashboards

4. **Scalability**
   - Horizontal scaling with multiple consumer instances
   - Kafka topic partitioning strategy
   - Load balancing for API

5. **Resilience**
   - Implement Dead Letter Queue (DLQ)
   - Circuit breakers for external dependencies
   - Graceful degradation strategies

## 🧑‍💻 Development

### Running in Development Mode

```bash
npm run dev
```

Uses `nodemon` for auto-reloading on code changes.

### Code Style

The project follows standard Node.js conventions:
- ES6+ features
- Async/await for asynchronous operations
- Clear error handling
- Comprehensive logging

## 📚 Additional Resources

- [Apache Kafka Documentation](https://kafka.apache.org/documentation/)
- [KafkaJS Client Library](https://kafka.js.org/)
- [Event-Driven Architecture Patterns](https://martinfowler.com/articles/201701-event-driven.html)
- [Docker Compose Documentation](https://docs.docker.com/compose/)

## 🐛 Troubleshooting

### Issue: "Kafka is not ready"

**Solution:**
```bash
# Check Kafka health
docker-compose ps

# Restart Kafka
docker-compose restart kafka

# Check Kafka logs
docker-compose logs kafka
```

### Issue: Consumer not receiving messages

**Solution:**
```bash
# Verify topic exists
docker-compose exec kafka kafka-topics --list --bootstrap-server localhost:9092

# Check consumer group
docker-compose exec kafka kafka-consumer-groups --bootstrap-server localhost:9092 --describe --group user-activity-consumer-group

# Restart consumer
docker-compose restart app-service
```

### Issue: Tests failing

**Solution:**
```bash
# Ensure all services are running
docker-compose up -d

# Wait for services to be ready
sleep 10

# Run tests
docker-compose exec app-service npm test
```

## 📄 License

MIT License - See LICENSE file for details

## 👥 Contributing

1. Fork the repository
2. Create a feature branch
3. Commit your changes
4. Push to the branch
5. Create a Pull Request

## 📞 Support

For issues and questions:
- Open a GitHub issue
- Check existing documentation
- Review logs for error details

---

**Built with ❤️ using Node.js, Express, and Apache Kafka**
