const EventStore = require('../../src/store/eventStore');

describe('EventStore', () => {
  let eventStore;

  beforeEach(() => {
    // Get singleton instance and clear it
    eventStore = EventStore.getInstance();
    eventStore.clear();
  });

  describe('Singleton Pattern', () => {
    test('should return the same instance', () => {
      const instance1 = EventStore.getInstance();
      const instance2 = EventStore.getInstance();

      expect(instance1).toBe(instance2);
    });
  });

  describe('addEvent', () => {
    test('should add new event successfully', () => {
      const event = {
        eventId: 'evt-123',
        userId: 'user123',
        eventType: 'LOGIN',
        timestamp: new Date().toISOString(),
        payload: {},
      };

      const result = eventStore.addEvent(event);

      expect(result).toBe(true);
      expect(eventStore.getEventCount()).toBe(1);
    });

    test('should implement idempotency - reject duplicate eventId', () => {
      const event = {
        eventId: 'evt-123',
        userId: 'user123',
        eventType: 'LOGIN',
        timestamp: new Date().toISOString(),
        payload: {},
      };

      const firstAdd = eventStore.addEvent(event);
      const secondAdd = eventStore.addEvent(event);

      expect(firstAdd).toBe(true);
      expect(secondAdd).toBe(false);
      expect(eventStore.getEventCount()).toBe(1);
    });

    test('should store multiple unique events', () => {
      const events = [
        { eventId: 'evt-1', userId: 'user1', eventType: 'LOGIN', timestamp: new Date().toISOString(), payload: {} },
        { eventId: 'evt-2', userId: 'user2', eventType: 'LOGOUT', timestamp: new Date().toISOString(), payload: {} },
        { eventId: 'evt-3', userId: 'user3', eventType: 'PRODUCT_VIEW', timestamp: new Date().toISOString(), payload: {} },
      ];

      events.forEach(event => eventStore.addEvent(event));

      expect(eventStore.getEventCount()).toBe(3);
    });
  });

  describe('hasEvent', () => {
    test('should return true for existing eventId', () => {
      const event = {
        eventId: 'evt-123',
        userId: 'user123',
        eventType: 'LOGIN',
        timestamp: new Date().toISOString(),
        payload: {},
      };

      eventStore.addEvent(event);

      expect(eventStore.hasEvent('evt-123')).toBe(true);
    });

    test('should return false for non-existing eventId', () => {
      expect(eventStore.hasEvent('non-existent')).toBe(false);
    });
  });

  describe('getAllEvents', () => {
    test('should return all stored events', () => {
      const events = [
        { eventId: 'evt-1', userId: 'user1', eventType: 'LOGIN', timestamp: new Date().toISOString(), payload: {} },
        { eventId: 'evt-2', userId: 'user2', eventType: 'LOGOUT', timestamp: new Date().toISOString(), payload: {} },
      ];

      events.forEach(event => eventStore.addEvent(event));

      const storedEvents = eventStore.getAllEvents();

      expect(storedEvents).toHaveLength(2);
      expect(storedEvents[0].eventId).toBe('evt-1');
      expect(storedEvents[1].eventId).toBe('evt-2');
    });

    test('should return copy of events array', () => {
      const event = {
        eventId: 'evt-123',
        userId: 'user123',
        eventType: 'LOGIN',
        timestamp: new Date().toISOString(),
        payload: {},
      };

      eventStore.addEvent(event);
      const events = eventStore.getAllEvents();
      events.push({ eventId: 'fake-event' });

      expect(eventStore.getEventCount()).toBe(1);
    });

    test('should return empty array when no events', () => {
      const events = eventStore.getAllEvents();

      expect(events).toEqual([]);
      expect(events).toHaveLength(0);
    });
  });

  describe('clear', () => {
    test('should remove all events', () => {
      const events = [
        { eventId: 'evt-1', userId: 'user1', eventType: 'LOGIN', timestamp: new Date().toISOString(), payload: {} },
        { eventId: 'evt-2', userId: 'user2', eventType: 'LOGOUT', timestamp: new Date().toISOString(), payload: {} },
      ];

      events.forEach(event => eventStore.addEvent(event));
      expect(eventStore.getEventCount()).toBe(2);

      eventStore.clear();

      expect(eventStore.getEventCount()).toBe(0);
      expect(eventStore.getAllEvents()).toEqual([]);
    });
  });
});
