const { validateEventPayload, createUserEvent, VALID_EVENT_TYPES } = require('../../src/utils/eventValidator');

describe('Event Validator Utils', () => {
  describe('validateEventPayload', () => {
    test('should return no errors for valid payload', () => {
      const payload = {
        userId: 'user123',
        eventType: 'LOGIN',
        payload: { device: 'mobile' },
      };

      const errors = validateEventPayload(payload);
      expect(errors).toHaveLength(0);
    });

    test('should return error when userId is missing', () => {
      const payload = {
        eventType: 'LOGIN',
      };

      const errors = validateEventPayload(payload);
      expect(errors).toContain('userId is required and must be a non-empty string');
    });

    test('should return error when userId is empty string', () => {
      const payload = {
        userId: '   ',
        eventType: 'LOGIN',
      };

      const errors = validateEventPayload(payload);
      expect(errors).toContain('userId is required and must be a non-empty string');
    });

    test('should return error when eventType is missing', () => {
      const payload = {
        userId: 'user123',
      };

      const errors = validateEventPayload(payload);
      expect(errors).toContain('eventType is required and must be a string');
    });

    test('should return error when eventType is invalid', () => {
      const payload = {
        userId: 'user123',
        eventType: 'INVALID_TYPE',
      };

      const errors = validateEventPayload(payload);
      expect(errors.length).toBeGreaterThan(0);
      expect(errors[0]).toContain('eventType must be one of');
    });

    test('should return error when payload is not an object', () => {
      const payload = {
        userId: 'user123',
        eventType: 'LOGIN',
        payload: 'invalid',
      };

      const errors = validateEventPayload(payload);
      expect(errors).toContain('payload must be an object');
    });

    test('should accept all valid event types', () => {
      VALID_EVENT_TYPES.forEach(type => {
        const payload = {
          userId: 'user123',
          eventType: type,
        };

        const errors = validateEventPayload(payload);
        expect(errors).toHaveLength(0);
      });
    });
  });

  describe('createUserEvent', () => {
    test('should create event with all required fields', () => {
      const body = {
        userId: 'user123',
        eventType: 'LOGIN',
        payload: { device: 'mobile' },
      };

      const event = createUserEvent(body);

      expect(event).toHaveProperty('eventId');
      expect(event).toHaveProperty('userId', 'user123');
      expect(event).toHaveProperty('eventType', 'LOGIN');
      expect(event).toHaveProperty('timestamp');
      expect(event).toHaveProperty('payload', { device: 'mobile' });
    });

    test('should generate unique eventId', () => {
      const body = {
        userId: 'user123',
        eventType: 'LOGIN',
      };

      const event1 = createUserEvent(body);
      const event2 = createUserEvent(body);

      expect(event1.eventId).not.toBe(event2.eventId);
    });

    test('should generate ISO 8601 timestamp', () => {
      const body = {
        userId: 'user123',
        eventType: 'LOGIN',
      };

      const event = createUserEvent(body);
      const isoRegex = /^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}\.\d{3}Z$/;
      
      expect(event.timestamp).toMatch(isoRegex);
    });

    test('should default payload to empty object when not provided', () => {
      const body = {
        userId: 'user123',
        eventType: 'LOGIN',
      };

      const event = createUserEvent(body);

      expect(event.payload).toEqual({});
    });

    test('should trim userId whitespace', () => {
      const body = {
        userId: '  user123  ',
        eventType: 'LOGIN',
      };

      const event = createUserEvent(body);

      expect(event.userId).toBe('user123');
    });
  });
});
