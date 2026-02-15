const request = require('supertest');
const { Kafka } = require('kafkajs');

// Wait utility
const wait = (ms) => new Promise(resolve => setTimeout(resolve, ms));

describe('Integration Tests - Event-Driven Flow', () => {
  const KAFKA_BROKER = process.env.KAFKA_BROKER || 'localhost:9093';
  const API_BASE_URL = process.env.API_BASE_URL || 'http://localhost:3000';
  
  let kafka;
  let admin;

  beforeAll(async () => {
    // Initialize Kafka admin client for setup/teardown
    kafka = new Kafka({
      clientId: 'integration-test',
      brokers: [KAFKA_BROKER],
      retry: {
        retries: 10,
        initialRetryTime: 300,
      },
    });

    admin = kafka.admin();
    
    try {
      await admin.connect();
      console.log('✅ Connected to Kafka for integration tests');
    } catch (error) {
      console.error('Failed to connect to Kafka:', error);
      throw error;
    }
  }, 60000);

  afterAll(async () => {
    if (admin) {
      await admin.disconnect();
    }
  });

  describe('End-to-End Event Flow', () => {
    test('should publish event via API and retrieve it from processed events', async () => {
      const eventPayload = {
        userId: 'integration-user-1',
        eventType: 'LOGIN',
        payload: {
          device: 'test-device',
          timestamp: Date.now(),
        },
      };

      // Step 1: Publish event via POST /events/generate
      const publishResponse = await request(API_BASE_URL)
        .post('/events/generate')
        .send(eventPayload);

      expect(publishResponse.status).toBe(201);
      expect(publishResponse.body).toHaveProperty('eventId');
      
      const { eventId } = publishResponse.body;

      // Step 2: Wait for consumer to process the event
      await wait(3000);

      // Step 3: Retrieve processed events via GET /events/processed
      const getResponse = await request(API_BASE_URL)
        .get('/events/processed');

      expect(getResponse.status).toBe(200);
      expect(getResponse.body).toHaveProperty('events');
      
      // Verify the event exists in processed events
      const processedEvent = getResponse.body.events.find(e => e.eventId === eventId);
      
      expect(processedEvent).toBeDefined();
      expect(processedEvent.userId).toBe(eventPayload.userId);
      expect(processedEvent.eventType).toBe(eventPayload.eventType);
    }, 30000);

    test('should handle multiple events and maintain idempotency', async () => {
      const uniqueUserId = `user-idempotency-${Date.now()}`;
      const events = [
        { userId: uniqueUserId, eventType: 'LOGIN', payload: { attempt: 1 } },
        { userId: uniqueUserId, eventType: 'PRODUCT_VIEW', payload: { productId: 'prod-123' } },
        { userId: uniqueUserId, eventType: 'LOGOUT', payload: { reason: 'manual' } },
      ];

      const eventIds = [];

      // Publish multiple events
      for (const event of events) {
        const response = await request(API_BASE_URL)
          .post('/events/generate')
          .send(event);

        expect(response.status).toBe(201);
        eventIds.push(response.body.eventId);
      }

      // Wait for processing
      await wait(3000);

      // Verify all events are processed
      const getResponse = await request(API_BASE_URL)
        .get('/events/processed');

      expect(getResponse.status).toBe(200);
      
      const processedEvents = getResponse.body.events.filter(e => 
        eventIds.includes(e.eventId)
      );

      expect(processedEvents).toHaveLength(events.length);
      
      // Verify unique event IDs (idempotency)
      const uniqueEventIds = new Set(processedEvents.map(e => e.eventId));
      expect(uniqueEventIds.size).toBe(events.length);
    }, 30000);

    test('should process events with different event types', async () => {
      const eventTypes = ['LOGIN', 'LOGOUT', 'PRODUCT_VIEW'];
      const uniqueUserId = `user-types-${Date.now()}`;
      const eventIds = [];

      for (const eventType of eventTypes) {
        const response = await request(API_BASE_URL)
          .post('/events/generate')
          .send({
            userId: uniqueUserId,
            eventType,
            payload: { type: eventType },
          });

        expect(response.status).toBe(201);
        eventIds.push(response.body.eventId);
      }

      // Wait for processing
      await wait(3000);

      const getResponse = await request(API_BASE_URL)
        .get('/events/processed');

      const processedEvents = getResponse.body.events.filter(e =>
        eventIds.includes(e.eventId)
      );

      expect(processedEvents).toHaveLength(eventTypes.length);
      
      // Verify all types are present
      const types = processedEvents.map(e => e.eventType);
      eventTypes.forEach(type => {
        expect(types).toContain(type);
      });
    }, 30000);

    test('should handle rapid event generation', async () => {
      const uniqueUserId = `user-rapid-${Date.now()}`;
      const eventCount = 10;
      const promises = [];

      // Generate multiple events rapidly
      for (let i = 0; i < eventCount; i++) {
        promises.push(
          request(API_BASE_URL)
            .post('/events/generate')
            .send({
              userId: uniqueUserId,
              eventType: 'PRODUCT_VIEW',
              payload: { sequence: i },
            })
        );
      }

      const responses = await Promise.all(promises);

      // All should succeed
      responses.forEach(response => {
        expect(response.status).toBe(201);
      });

      const eventIds = responses.map(r => r.body.eventId);

      // Wait for processing
      await wait(5000);

      const getResponse = await request(API_BASE_URL)
        .get('/events/processed');

      const processedEvents = getResponse.body.events.filter(e =>
        eventIds.includes(e.eventId)
      );

      // All events should be processed
      expect(processedEvents.length).toBe(eventCount);
    }, 60000);
  });

  describe('API Validation', () => {
    test('should return 400 for invalid event type', async () => {
      const response = await request(API_BASE_URL)
        .post('/events/generate')
        .send({
          userId: 'test-user',
          eventType: 'INVALID_TYPE',
        });

      expect(response.status).toBe(400);
      expect(response.body).toHaveProperty('error', 'Validation failed');
    });

    test('should return 400 for missing userId', async () => {
      const response = await request(API_BASE_URL)
        .post('/events/generate')
        .send({
          eventType: 'LOGIN',
        });

      expect(response.status).toBe(400);
      expect(response.body.details).toContain('userId is required and must be a non-empty string');
    });
  });

  describe('Health Check', () => {
    test('should return healthy status', async () => {
      const response = await request(API_BASE_URL).get('/health');

      expect(response.status).toBe(200);
      expect(response.body).toHaveProperty('status', 'healthy');
      expect(response.body).toHaveProperty('service', 'kafka-event-microservice');
    });
  });
});
