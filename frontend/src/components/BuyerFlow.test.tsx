import { act, render, screen, waitFor } from '@testing-library/react';
import userEvent from '@testing-library/user-event';
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest';
import { BuyerView } from './BuyerView';

class MockEventSource {
  static instances: MockEventSource[] = [];
  url: string;
  onopen: ((ev: Event) => void) | null = null;
  onerror: ((ev: Event) => void) | null = null;
  private listeners = new Map<string, Set<EventListener>>();

  constructor(url: string) {
    this.url = url;
    MockEventSource.instances.push(this);
    queueMicrotask(() => {
      this.onopen?.(new Event('open'));
    });
  }

  addEventListener(type: string, listener: EventListener) {
    if (!this.listeners.has(type)) {
      this.listeners.set(type, new Set());
    }
    this.listeners.get(type)!.add(listener);
  }

  removeEventListener(type: string, listener: EventListener) {
    this.listeners.get(type)?.delete(listener);
  }

  emit(type: string, data: unknown) {
    const event = new MessageEvent(type, { data: JSON.stringify(data) });
    for (const listener of this.listeners.get(type) ?? []) {
      listener(event);
    }
  }

  triggerReconnect() {
    this.onerror?.(new Event('error'));
    this.onopen?.(new Event('open'));
  }

  close() {
    // noop
  }
}

const EVENT_ID = '22222222-2222-2222-2222-222222222222';
const SEAT_ID = '33333333-3333-3333-3333-333333333331';

describe('BuyerView & SeatMap critical UI behavior', () => {
  beforeEach(() => {
    MockEventSource.instances = [];
    window.sessionStorage.clear();
    vi.stubGlobal('EventSource', MockEventSource);
    vi.stubGlobal('crypto', {
      randomUUID: () => '11111111-1111-1111-1111-111111111111',
    });
  });

  afterEach(() => {
    vi.unstubAllGlobals();
    vi.restoreAllMocks();
  });

  it('renders seat legend, acquires hold with server countdown, handles 409 conflicts, retries failed checkout, and refreshes snapshot on SSE reconnect', async () => {
    let seatStatus: 'AVAILABLE' | 'HELD' | 'BOOKED' = 'AVAILABLE';
    let heldByBuyerId: string | null = null;
    let activeHoldId: string | null = null;
    let checkoutAttemptCount = 0;
    let eventFetchCount = 0;

    const nowMs = Date.now();
    const serverNow = new Date(nowMs).toISOString();
    const expiresAt = new Date(nowMs + 115_000).toISOString();

    const fetchMock = vi.fn(async (input: RequestInfo | URL, init?: RequestInit) => {
      const url = String(input);
      const method = init?.method ?? 'GET';

      if (url === '/api/events' && method === 'GET') {
        return new Response(
          JSON.stringify([
            {
              id: EVENT_ID,
              slug: 'single-seat-drop',
              name: 'VIP Backstage Pass — Single-Seat Concurrency Drop',
              venue: 'Studio Vault',
              eventType: 'SINGLE_SEAT_DEMO',
              startsAt: serverNow,
              demoIsolated: false,
              counts: {
                total: 1,
                available: seatStatus === 'AVAILABLE' ? 1 : 0,
                held: seatStatus === 'HELD' ? 1 : 0,
                booked: seatStatus === 'BOOKED' ? 1 : 0,
              },
            },
          ]),
          { status: 200 }
        );
      }

      if (url === '/api/sessions' && method === 'POST') {
        return new Response(
          JSON.stringify({
            buyerId: 'buyer-a-id',
            sessionToken: 'token-buyer-a',
            displayName: 'Buyer-A',
            simulated: false,
            createdAt: serverNow,
          }),
          { status: 201 }
        );
      }

      if (url === '/api/buyers/me/state' && method === 'GET') {
        return new Response(
          JSON.stringify({
            buyerId: 'buyer-a-id',
            displayName: 'Buyer-A',
            serverNow,
            activeHolds:
              activeHoldId && seatStatus === 'HELD'
                ? [
                    {
                      holdId: activeHoldId,
                      eventId: EVENT_ID,
                      seatId: SEAT_ID,
                      seatCode: 'A1',
                      section: 'Backstage Vault',
                      priceCents: 25000,
                      buyerId: 'buyer-a-id',
                      status: 'ACTIVE',
                      expiresAt,
                      serverNow,
                    },
                  ]
                : [],
            recentCheckouts: [],
          }),
          { status: 200 }
        );
      }

      if (url === `/api/events/${EVENT_ID}` && method === 'GET') {
        eventFetchCount++;
        return new Response(
          JSON.stringify({
            id: EVENT_ID,
            slug: 'single-seat-drop',
            name: 'VIP Backstage Pass — Single-Seat Concurrency Drop',
            venue: 'Studio Vault',
            eventType: 'SINGLE_SEAT_DEMO',
            startsAt: serverNow,
            demoIsolated: false,
            serverNow,
            counts: {
              total: 1,
              available: seatStatus === 'AVAILABLE' ? 1 : 0,
              held: seatStatus === 'HELD' ? 1 : 0,
              booked: seatStatus === 'BOOKED' ? 1 : 0,
            },
            seats: [
              {
                id: SEAT_ID,
                eventId: EVENT_ID,
                rowLabel: 'A',
                seatNumber: 1,
                seatCode: 'A1',
                section: 'Backstage Vault',
                priceCents: 25000,
                status: seatStatus,
                activeHoldId,
                heldByBuyerId,
                holdExpiresAt: seatStatus === 'HELD' ? expiresAt : null,
              },
            ],
          }),
          { status: 200, headers: { 'X-DropEngine-Replica': 'api-1' } }
        );
      }

      if (url === `/api/events/${EVENT_ID}/holds` && method === 'POST') {
        if (seatStatus !== 'AVAILABLE') {
          return new Response(
            JSON.stringify({
              code: 'SEAT_ALREADY_HELD',
              message: 'Seat A1 is currently held by another buyer',
              status: 409,
              timestamp: serverNow,
            }),
            { status: 409 }
          );
        }
        seatStatus = 'HELD';
        heldByBuyerId = 'buyer-a-id';
        activeHoldId = 'hold-1';
        return new Response(
          JSON.stringify({
            holdId: 'hold-1',
            eventId: EVENT_ID,
            seatId: SEAT_ID,
            seatCode: 'A1',
            section: 'Backstage Vault',
            priceCents: 25000,
            buyerId: 'buyer-a-id',
            status: 'ACTIVE',
            expiresAt,
            serverNow,
          }),
          { status: 201 }
        );
      }

      if (url === '/api/holds/hold-1/checkout' && method === 'POST') {
        checkoutAttemptCount++;
        const isFirst = checkoutAttemptCount === 1;
        return new Response(
          JSON.stringify({
            attemptId: isFirst ? 'attempt-1' : 'attempt-2',
            holdId: 'hold-1',
            eventId: EVENT_ID,
            seatId: SEAT_ID,
            seatCode: 'A1',
            buyerId: 'buyer-a-id',
            amountCents: 25000,
            paymentMode: isFirst ? 'FAIL' : 'SUCCEED',
            status: isFirst ? 'FAILED' : 'CONFIRMED',
            failureReason: isFirst ? 'Simulated payment declined' : null,
            paymentReference: isFirst ? null : 'PAY-123456',
            reversalRecorded: false,
            reversalReference: null,
            reversalReason: null,
            bookingId: isFirst ? null : 'booking-1',
            ticketReference: isFirst ? null : 'DRP-987654',
            holdExpiresAt: expiresAt,
            serverNow,
            createdAt: serverNow,
            completedAt: serverNow,
          }),
          { status: 201 }
        );
      }

      return new Response('{}', { status: 404 });
    });

    vi.stubGlobal('fetch', fetchMock);

    const user = userEvent.setup();
    render(<BuyerView />);

    // Legend & seat appear
    const seatBtn = await screen.findByRole('button', { name: /Seat A1 - Available/i });
    expect(screen.getByLabelText('Seat status legend')).toHaveTextContent('Available');
    expect(screen.getByLabelText('Seat status legend')).toHaveTextContent('Held');
    expect(screen.getByLabelText('Seat status legend')).toHaveTextContent('Booked');

    // Click seat -> creates hold and displays server-aligned countdown
    await user.click(seatBtn);
    await waitFor(() => {
      expect(screen.getByTestId('hold-countdown')).toBeInTheDocument();
    });
    expect(screen.getByTestId('hold-countdown').textContent).toMatch(/01:5[0-9]/);

    // Simulate payment failure and retry while hold remains active
    await user.click(screen.getByRole('button', { name: /Simulate Decline/i }));
    await user.click(screen.getByRole('button', { name: /Start Checkout/i }));

    await waitFor(() => {
      expect(screen.getByTestId('checkout-status-badge')).toHaveTextContent('FAILED');
    });

    // Retry payment -> Confirmed + ticket reference shown
    await user.click(screen.getByRole('button', { name: /Approve Payment/i }));
    await user.click(screen.getByRole('button', { name: /Retry Payment/i }));

    await waitFor(() => {
      expect(screen.getByTestId('checkout-status-badge')).toHaveTextContent('CONFIRMED');
      expect(screen.getByTestId('ticket-reference')).toHaveTextContent('DRP-987654');
    });

    // Verify SSE reconnect triggers snapshot refresh
    const fetchesBeforeReconnect = eventFetchCount;
    const eventStream = MockEventSource.instances.find((s) =>
      s.url.includes(`/api/events/${EVENT_ID}/stream`)
    );
    expect(eventStream).toBeDefined();

    await act(async () => {
      eventStream!.triggerReconnect();
    });

    await waitFor(() => {
      expect(eventFetchCount).toBeGreaterThan(fetchesBeforeReconnect);
    });
  });

  it('displays HTTP 409 conflict banner when seat is held by another buyer', async () => {
    const serverNow = new Date().toISOString();
    const expiresAt = new Date(Date.now() + 90_000).toISOString();

    vi.stubGlobal(
      'fetch',
      vi.fn(async (input: RequestInfo | URL, init?: RequestInit) => {
        const url = String(input);
        const method = init?.method ?? 'GET';
        if (url === '/api/events') {
          return new Response(
            JSON.stringify([
              {
                id: EVENT_ID,
                slug: 'single-seat-drop',
                name: 'Single Seat Drop',
                venue: 'Vault',
                eventType: 'SINGLE_SEAT_DEMO',
                startsAt: serverNow,
                demoIsolated: false,
                counts: { total: 1, available: 0, held: 1, booked: 0 },
              },
            ]),
            { status: 200 }
          );
        }
        if (url === '/api/sessions' && method === 'POST') {
          return new Response(
            JSON.stringify({
              buyerId: 'buyer-b-id',
              sessionToken: 'token-b',
              displayName: 'Buyer-B',
              simulated: false,
              createdAt: serverNow,
            }),
            { status: 201 }
          );
        }
        if (url === '/api/buyers/me/state') {
          return new Response(
            JSON.stringify({
              buyerId: 'buyer-b-id',
              displayName: 'Buyer-B',
              serverNow,
              activeHolds: [],
              recentCheckouts: [],
            }),
            { status: 200 }
          );
        }
        if (url === `/api/events/${EVENT_ID}` && method === 'GET') {
          return new Response(
            JSON.stringify({
              id: EVENT_ID,
              slug: 'single-seat-drop',
              name: 'Single Seat Drop',
              venue: 'Vault',
              eventType: 'SINGLE_SEAT_DEMO',
              startsAt: serverNow,
              demoIsolated: false,
              serverNow,
              counts: { total: 1, available: 0, held: 1, booked: 0 },
              seats: [
                {
                  id: SEAT_ID,
                  eventId: EVENT_ID,
                  rowLabel: 'A',
                  seatNumber: 1,
                  seatCode: 'A1',
                  section: 'Vault',
                  priceCents: 25000,
                  status: 'HELD',
                  activeHoldId: 'other-hold',
                  heldByBuyerId: 'other-buyer',
                  holdExpiresAt: expiresAt,
                },
              ],
            }),
            { status: 200 }
          );
        }
        if (url === `/api/events/${EVENT_ID}/holds` && method === 'POST') {
          return new Response(
            JSON.stringify({
              code: 'SEAT_ALREADY_HELD',
              message: 'Seat A1 is currently held by another buyer',
              status: 409,
              timestamp: serverNow,
            }),
            { status: 409 }
          );
        }
        return new Response('{}', { status: 404 });
      })
    );

    const user = userEvent.setup();
    render(<BuyerView />);

    const seatBtn = await screen.findByRole('button', { name: /Seat A1 - Held/i });
    await user.click(seatBtn);

    const alert = await screen.findByRole('alert');
    expect(alert).toHaveTextContent(/Booking Conflict \(HTTP 409\)/i);
  });
});
