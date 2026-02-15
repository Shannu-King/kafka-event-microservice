# Architecture Documentation

## System Architecture Overview

This document provides a comprehensive overview of the architectural decisions, design patterns, and technical implementation details for the Kafka Event-Driven Microservice.

## Table of Contents
1. [High-Level Architecture](#high-level-architecture)
2. [Component Details](#component-details)
3. [Data Flow](#data-flow)
4. [Design Patterns](#design-patterns)
5. [Scalability Considerations](#scalability-considerations)
6. [Security Considerations](#security-considerations)
7. [Future Enhancements](#future-enhancements)

## High-Level Architecture

### Architecture Diagram

```
┌─────────────────────────────────────────────────────────────────┐
│                         Client Layer                             │
│                    (HTTP Clients, APIs)                          │
└─────────────────────┬───────────────────────────────────────────┘
                      │
                      │ HTTP/REST
                      ▼
┌─────────────────────────────────────────────────────────────────┐
│                      API Gateway Layer                           │
│                     (Express.js Server)                          │
│  ┌──────────────┐  ┌──────────────┐  ┌──────────────┐         │
│  │   Routes     │  │  Validation  │  │ Error Handler│         │
│  │  /events/*   │──│   Middleware │──│              │         │
│  └──────────────┘  └──────────────┘  └──────────────┘         │
└─────────┬──────────────────────────────────┬────────────────────┘
          │                                   │
          │ Publish Events                    │ Query Events
          ▼                                   ▼
┌─────────────────────┐           ┌──────────────────────┐
│   Kafka Producer    │           │    Event Store       │
│   (KafkaJS Client)  │           │   (In-Memory)        │
│                     │           │  ┌───────────────┐   │
│  - Retry Logic      │           │  │  Events Array │   │
│  - Partitioning     │           │  │  EventID Set  │   │
│  - Error Handling   │           │  └───────────────┘   │
└──────────┬──────────┘           └──────────▲───────────┘
           │                                  │
           │ Kafka Protocol                   │
           ▼                                  │
┌──────────────────────────────────────────┐ │
│         Apache Kafka Cluster             │ │
│  ┌────────────────────────────────────┐  │ │
│  │  Topic: user-activity-events       │  │ │
│  │  Partitions: 1 (configurable)      │  │ │
│  │  Replication Factor: 1             │  │ │
│  └────────────────────────────────────┘  │ │
│                                           │ │
│  ┌────────────────────────────────────┐  │ │
│  │      Zookeeper Coordination        │  │ │
│  └────────────────────────────────────┘  │ │
└───────────────────┬───────────────────────┘ │
                    │                          │
                    │ Subscribe                │
                    ▼                          │
┌─────────────────────────────────────────┐   │
│         Kafka Consumer                  │   │
│     (Consumer Group: user-activity-)    │   │
│                                         │   │
│  - Message Processing                   │   │
│  - Idempotency Check                    │───┘
│  - Error Recovery                       │ Store Event
│  - Offset Management                    │
└─────────────────────────────────────────┘
```

## Component Details

### 1. Express API Server (`src/server.js`)

**Responsibilities:**
- HTTP request handling
- Middleware orchestration
- Lifecycle management (startup/shutdown)
- Health check endpoint

**Key Features:**
- Graceful shutdown handling (SIGTERM, SIGINT)
- Error boundary middleware
- JSON request parsing
- Environment configuration loading

**Configuration:**
- PORT: Application listening port
- NODE_ENV: Environment mode

### 2. Kafka Producer (`src/kafka/producer.js`)

**Purpose:** Publishes UserEvents to Kafka topics with reliability guarantees.

**Implementation Details:**

```javascript
Key Features:
- Connection pooling
- Automatic reconnection
- Exponential backoff retry (max 5 retries, 30s timeout)
- Partitioning by userId (ensures user event ordering)
- Message key-value structure
```

**Producer Configuration:**
- `allowAutoTopicCreation: true` - Creates topics automatically
- `transactionTimeout: 30000` - 30-second transaction timeout
- `retry.retries: 5` - Maximum retry attempts
- `retry.multiplier: 2` - Exponential backoff multiplier

**Message Structure:**
```javascript
{
  key: userId,              // For partitioning
  value: JSON.stringify(event),
  headers: {
    eventType: string      // For filtering/routing
  }
}
```

### 3. Kafka Consumer (`src/kafka/consumer.js`)

**Purpose:** Consumes events from Kafka, processes them, and ensures idempotency.

**Consumer Group Strategy:**
- Group ID: `user-activity-consumer-group`
- Single consumer per group (can scale to multiple instances)
- Offset management: Automatic commit after successful processing
- `fromBeginning: true` - Processes historical events on first connection

**Processing Pipeline:**
```
1. Receive Message from Kafka
2. Parse JSON payload
3. Idempotency Check (via EventStore.hasEvent)
4. Process Event (log details)
5. Store in EventStore
6. Commit Offset (automatic)
```

**Error Handling:**
- Malformed JSON: Logged, not crashing consumer
- Processing errors: Logged, offset committed to skip poison messages
- Connection errors: Automatic reconnection

**Configuration:**
- `sessionTimeout: 30000` - Consumer session timeout
- `heartbeatInterval: 3000` - Heartbeat frequency
- `retry.retries: 5` - Connection retry attempts

### 4. Event Store (`src/store/eventStore.js`)

**Purpose:** In-memory storage with idempotency guarantees.

**Design Pattern:** Singleton

**Data Structures:**
```javascript
{
  events: Array<UserEvent>,     // Ordered list of events
  eventIdSet: Set<string>       // O(1) duplicate detection
}
```

**Operations:**
- `addEvent(event)` - O(1) add with duplicate check
- `hasEvent(eventId)` - O(1) lookup
- `getAllEvents()` - O(n) retrieval (returns copy)
- `clear()` - O(n) reset

**Thread Safety:** JavaScript single-threaded, no locking needed

**Persistence:** None (in-memory only). For production, implement:
- PostgreSQL with unique constraint on eventId
- MongoDB with unique index
- Redis for distributed caching

### 5. Event Validator (`src/utils/eventValidator.js`)

**Purpose:** Validates incoming event payloads before processing.

**Validation Rules:**

| Field | Type | Required | Constraints |
|-------|------|----------|-------------|
| userId | string | Yes | Non-empty, trimmed |
| eventType | string | Yes | One of: LOGIN, LOGOUT, PRODUCT_VIEW |
| payload | object | No | Must be object if provided |

**Functions:**
- `validateEventPayload(body)` - Returns array of error messages
- `createUserEvent(body)` - Generates complete UserEvent with UUID and timestamp

**Event Generation:**
```javascript
eventId: uuidv4()                    // Cryptographically random UUID
timestamp: new Date().toISOString()  // ISO 8601 format
```

### 6. Event Routes (`src/routes/eventRoutes.js`)

**Purpose:** HTTP endpoint handlers for event operations.

**Endpoints:**

#### POST /events/generate
- **Purpose:** Accept event, validate, publish to Kafka
- **Success:** 201 Created with eventId
- **Errors:** 400 (validation), 500 (Kafka failure)

#### GET /events/processed
- **Purpose:** Retrieve all processed events
- **Success:** 200 OK with event array
- **Response Format:** Paginated in production

## Data Flow

### Event Publication Flow

```
Client → API → Validation → UUID Generation → Kafka Producer → Kafka Broker
  |            |                |                    |              |
  POST       Express         eventValidator      publishEvent    Topic Write
  JSON       Route            validates           retry logic    Partition 0
             Handler          payload             w/ backoff
```

### Event Consumption Flow

```
Kafka Broker → Consumer Group → Message Handler → Idempotency Check → Event Store
     |              |                  |                  |               |
  Partition 0   Subscribe to      Parse JSON        hasEvent()      addEvent()
  Offset N      Topic             Extract data      (Set lookup)    (Array push)
                user-activity-    Log details       Skip if exists  Store unique
                events                                              events only
```

### End-to-End Request Flow

```mermaid
sequenceDiagram
    participant C as Client
    participant A as API Server
    participant P as Producer
    participant K as Kafka
    participant CS as Consumer
    participant ES as Event Store

    C->>A: POST /events/generate
    A->>A: Validate payload
    A->>A: Generate eventId & timestamp
    A->>P: publishEvent(userEvent)
    P->>K: Send to user-activity-events
    K-->>P: Ack
    P-->>A: Success
    A-->>C: 201 Created {eventId}

    K->>CS: Deliver message
    CS->>ES: hasEvent(eventId)?
    ES-->>CS: false
    CS->>ES: addEvent(event)
    CS->>CS: Log processing

    C->>A: GET /events/processed
    A->>ES: getAllEvents()
    ES-->>A: Array of events
    A-->>C: 200 OK {events}
```

## Design Patterns

### 1. Singleton Pattern (Event Store)

**Why:** Ensure single source of truth for processed events across the application.

**Implementation:**
```javascript
class EventStore {
  constructor() {
    if (EventStore.instance) {
      return EventStore.instance;
    }
    EventStore.instance = this;
  }
}
```

### 2. Dependency Injection (Routes)

**Why:** Testability and loose coupling.

**Implementation:**
```javascript
function createEventRoutes(kafkaProducer, eventStore) {
  const router = express.Router();
  // Routes use injected dependencies
  return router;
}
```

### 3. Factory Pattern (Event Creation)

**Why:** Centralize event creation logic with validation.

**Implementation:**
```javascript
function createUserEvent(body) {
  return {
    eventId: uuidv4(),
    userId: body.userId.trim(),
    eventType: body.eventType,
    timestamp: new Date().toISOString(),
    payload: body.payload || {},
  };
}
```

### 4. Publish-Subscribe Pattern (Kafka)

**Why:** Decouple producers and consumers, enable scalability.

**Characteristics:**
- Producers don't know about consumers
- Multiple consumers can subscribe
- Asynchronous communication
- Event persistence in Kafka

### 5. Idempotent Consumer Pattern

**Why:** Ensure exactly-once processing semantics despite at-least-once delivery.

**Implementation:**
```javascript
if (this.eventStore.hasEvent(event.eventId)) {
  console.log('Duplicate event detected (skipped)');
  return;
}
this.eventStore.addEvent(event);
```

## Scalability Considerations

### Horizontal Scaling

**Application Instances:**
- Deploy multiple app instances behind a load balancer
- Each instance runs its own consumer in the same consumer group
- Kafka automatically distributes partitions across consumers

**Example:**
```
3 instances → 3 partitions → Each instance consumes 1 partition
```

**Kafka Partitioning Strategy:**
- Partition by `userId` ensures ordered processing per user
- Increase partition count for higher throughput
- Formula: `partitions = max_throughput / partition_throughput`

### Vertical Scaling

**Producer Optimization:**
- Batch messages (not implemented, future enhancement)
- Compression (snappy, gzip)
- Async send with callbacks

**Consumer Optimization:**
- Parallel processing within partition (careful with order)
- Increase `fetch.min.bytes` to batch fetch
- Tune `max.poll.records`

### Load Distribution

**API Layer:**
- Use NGINX/HAProxy for load balancing
- Session-less design (stateless API)
- Health check endpoint for LB probes

**Kafka Layer:**
- Multiple brokers (3+ for production)
- Replication factor ≥ 3
- Leader election for high availability

### Caching Strategy (Future)

**Read-Heavy Workloads:**
- Cache processed events in Redis
- TTL-based invalidation
- Cache-aside pattern

### Database Scaling (Production)

**Replace In-Memory Store:**
- PostgreSQL with indexing on eventId
- Sharding by userId or timestamp
- Read replicas for GET requests

## Security Considerations

### Current Implementation
- No authentication (development focus)
- Basic input validation
- Environment variable configuration

### Production Security Checklist

**1. API Security:**
- [ ] JWT authentication
- [ ] Rate limiting (API gateway)
- [ ] Input sanitization
- [ ] CORS configuration
- [ ] HTTPS/TLS encryption

**2. Kafka Security:**
- [ ] SASL/SCRAM authentication
- [ ] SSL/TLS encryption
- [ ] ACLs for topic access
- [ ] Network segmentation

**3. Data Security:**
- [ ] PII encryption in events
- [ ] Event retention policies
- [ ] GDPR compliance (right to erasure)
- [ ] Audit logging

**4. Infrastructure:**
- [ ] Docker image scanning
- [ ] Secrets management (Vault)
- [ ] Network policies
- [ ] Container security

### Threat Model

**Threats:**
1. Unauthorized event publication → **Mitigation:** API authentication
2. Event tampering → **Mitigation:** Digital signatures
3. Replay attacks → **Mitigation:** Timestamp validation + idempotency
4. Data exfiltration → **Mitigation:** Encryption at rest/transit

## Future Enhancements

### 1. Dead Letter Queue (DLQ)

**Purpose:** Handle poison messages that fail processing repeatedly.

**Implementation:**
```javascript
if (retries > MAX_RETRIES) {
  await dlqProducer.send({
    topic: 'user-activity-events-dlq',
    message: failedMessage
  });
}
```

### 2. Event Schema Registry

**Purpose:** Version control for event schemas, backward compatibility.

**Tools:**
- Confluent Schema Registry
- Avro serialization
- Schema evolution policies

### 3. CQRS Pattern

**Purpose:** Separate read and write models.

**Architecture:**
```
Write Model → Kafka → Read Model (Materialized View)
Commands     Events    Queries
```

### 4. Event Sourcing

**Purpose:** Store all state changes as sequence of events.

**Benefits:**
- Complete audit trail
- Time-travel debugging
- Rebuild state from events

### 5. Monitoring & Observability

**Metrics (Prometheus):**
- `kafka_producer_message_rate`
- `kafka_consumer_lag`
- `api_request_duration_seconds`
- `event_processing_errors_total`

**Logging (ELK Stack):**
- Structured logging (JSON format)
- Correlation IDs for tracing
- Log aggregation

**Tracing (Jaeger):**
- Distributed tracing
- End-to-end request tracking
- Performance bottleneck identification

### 6. Batch Processing

**Purpose:** Process multiple events efficiently.

**Implementation:**
```javascript
consumer.run({
  eachBatch: async ({ batch }) => {
    const events = batch.messages.map(m => JSON.parse(m.value));
    await eventStore.addBatch(events);
  }
});
```

### 7. Stream Processing

**Purpose:** Real-time analytics and transformations.

**Tools:**
- Kafka Streams
- Apache Flink
- ksqlDB

**Use Cases:**
- Real-time aggregations
- Event filtering/routing
- Complex event processing

## Performance Benchmarks

### Target Metrics (Single Instance)

| Metric | Target | Notes |
|--------|--------|-------|
| Event Publish Latency | <50ms | p99 |
| Event Processing Latency | <100ms | End-to-end |
| Throughput | 1000 events/s | Single partition |
| API Response Time | <100ms | Read operations |

### Bottlenecks

**Identified:**
1. Network I/O to Kafka
2. JSON serialization/deserialization
3. In-memory storage (linear scan for getAllEvents)

**Optimizations:**
1. Connection pooling (implemented)
2. Use native JSON parser
3. Pagination + indexing (future)

## Conclusion

This architecture provides a solid foundation for event-driven microservices with:
- ✅ Clear separation of concerns
- ✅ Scalability through partitioning
- ✅ Reliability with retry logic
- ✅ Idempotency guarantees
- ✅ Comprehensive testing
- ✅ Production-ready patterns

The system is designed to be **extended** with additional features while maintaining **backward compatibility** and **operational simplicity**.

---

**Document Version:** 1.0  
**Last Updated:** February 13, 2026  
**Author:** Backend Engineering Team
