const request = require('supertest');
const express = require('express');
const createEventRoutes = require('../../src/routes/eventRoutes');
const EventStore = require('../../src/store/eventStore');

// Mock Kafka Producer
const mockKafkaProducer = {
  publishEvent: jest.fn(),
};

describe('Event Routes', () => {
  let app;
  let eventStore;

  beforeEach(() => {
    // Setup Express app with routes
    app = express();
    app.use(express.json());
    
    eventStore = EventStore.getInstance();
    eventStore.clear();
    
    app.use('/events', createEventRoutes(mockKafkaProducer, eventStore));
    
    // Clear mock calls
    mockKafkaProducer.publishEvent.mockClear();
  });

  describe('POST /events/generate', () => {
    test('should generate event successfully with valid payload', async () => {
      mockKafkaProducer.publishEvent.mockResolvedValue({});

      const response = await request(app)
        .post('/events/generate')
        .send({
          userId: 'user123',
          eventType: 'LOGIN',
          payload: { device: 'mobile' },
        });

      expect(response.status).toBe(201);
      expect(response.body).toHaveProperty('eventId');
      expect(response.body).toHaveProperty('userId', 'user123');
      expect(response.body).toHaveProperty('eventType', 'LOGIN');
      expect(response.body).toHaveProperty('timestamp');
      expect(mockKafkaProducer.publishEvent).toHaveBeenCalledTimes(1);
    });

    test('should return 400 when userId is missing', async () => {
      const response = await request(app)
        .post('/events/generate')
        .send({
          eventType: 'LOGIN',
        });

      expect(response.status).toBe(400);
      expect(response.body).toHaveProperty('error', 'Validation failed');
      expect(response.body.details).toContain('userId is required and must be a non-empty string');
    });

    test('should return 400 when eventType is invalid', async () => {
      const response = await request(app)
        .post('/events/generate')
        .send({
          userId: 'user123',
          eventType: 'INVALID_TYPE',
        });

      expect(response.status).toBe(400);
      expect(response.body).toHaveProperty('error', 'Validation failed');
    });

    test('should return 500 when Kafka publish fails', async () => {
      mockKafkaProducer.publishEvent.mockRejectedValue(new Error('Kafka error'));

      const response = await request(app)
        .post('/events/generate')
        .send({
          userId: 'user123',
          eventType: 'LOGIN',
        });

      expect(response.status).toBe(500);
      expect(response.body).toHaveProperty('error', 'Failed to generate event');
    });

    test('should accept all valid event types', async () => {
      mockKafkaProducer.publishEvent.mockResolvedValue({});
      const validTypes = ['LOGIN', 'LOGOUT', 'PRODUCT_VIEW'];

      for (const type of validTypes) {
        const response = await request(app)
          .post('/events/generate')
          .send({
            userId: 'user123',
            eventType: type,
          });

        expect(response.status).toBe(201);
      }
    });
  });

  describe('GET /events/processed', () => {
    test('should return empty array when no events processed', async () => {
      const response = await request(app).get('/events/processed');

      expect(response.status).toBe(200);
      expect(response.body).toHaveProperty('count', 0);
      expect(response.body).toHaveProperty('events', []);
    });

    test('should return all processed events', async () => {
      const events = [
        {
          eventId: 'evt-1',
          userId: 'user1',
          eventType: 'LOGIN',
          timestamp: new Date().toISOString(),
          payload: {},
        },
        {
          eventId: 'evt-2',
          userId: 'user2',
          eventType: 'LOGOUT',
          timestamp: new Date().toISOString(),
          payload: { reason: 'timeout' },
        },
      ];

      events.forEach(event => eventStore.addEvent(event));

      const response = await request(app).get('/events/processed');

      expect(response.status).toBe(200);
      expect(response.body.count).toBe(2);
      expect(response.body.events).toHaveLength(2);
      expect(response.body.events[0]).toHaveProperty('eventId', 'evt-1');
      expect(response.body.events[1]).toHaveProperty('eventId', 'evt-2');
    });

    test('should return events with correct structure', async () => {
      const event = {
        eventId: 'evt-123',
        userId: 'user123',
        eventType: 'PRODUCT_VIEW',
        timestamp: new Date().toISOString(),
        payload: { productId: 'prod-456' },
      };

      eventStore.addEvent(event);

      const response = await request(app).get('/events/processed');

      expect(response.status).toBe(200);
      expect(response.body.events[0]).toMatchObject({
        eventId: event.eventId,
        userId: event.userId,
        eventType: event.eventType,
        timestamp: event.timestamp,
        payload: event.payload,
      });
    });
  });
});
