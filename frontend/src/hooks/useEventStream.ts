import { useEffect, useRef, useState } from 'react';
import type { LiveEventMessage, StreamConnectionState } from '../types';

const STREAM_EVENT_TYPES = [
  'SEAT_HELD',
  'SEAT_RELEASED',
  'HOLD_EXPIRED',
  'BOOKING_CONFIRMED',
  'CHECKOUT_FAILED',
  'CHECKOUT_EXPIRED',
  'CHECKOUT_REVERSED',
  'PAYMENT_DEDUPLICATED',
  'DEMO_EVENT_CREATED',
];

interface UseEventStreamOptions {
  streamUrl: string | null;
  onMessage: (msg: LiveEventMessage) => void;
  onReconnect: () => void;
}

export function useEventStream({
  streamUrl,
  onMessage,
  onReconnect,
}: UseEventStreamOptions): StreamConnectionState {
  const [connectionState, setConnectionState] = useState<StreamConnectionState>('connecting');
  const onMessageRef = useRef(onMessage);
  const onReconnectRef = useRef(onReconnect);
  onMessageRef.current = onMessage;
  onReconnectRef.current = onReconnect;

  useEffect(() => {
    if (!streamUrl || typeof EventSource === 'undefined') {
      return;
    }

    let hadDisconnect = false;
    setConnectionState('connecting');

    const source = new EventSource(streamUrl);

    source.onopen = () => {
      setConnectionState('connected');
      if (hadDisconnect) {
        hadDisconnect = false;
        onReconnectRef.current();
      }
    };

    source.addEventListener('connected', () => {
      setConnectionState('connected');
    });

    source.onerror = () => {
      hadDisconnect = true;
      setConnectionState('reconnecting');
    };

    const listeners: Array<[string, EventListener]> = STREAM_EVENT_TYPES.map((eventType) => {
      const handler: EventListener = (event) => {
        try {
          const parsed = JSON.parse((event as MessageEvent).data) as LiveEventMessage;
          onMessageRef.current(parsed);
        } catch {
          // ignore malformed payload
        }
      };
      source.addEventListener(eventType, handler);
      return [eventType, handler];
    });

    return () => {
      for (const [eventType, handler] of listeners) {
        source.removeEventListener(eventType, handler);
      }
      source.close();
    };
  }, [streamUrl]);

  return connectionState;
}
