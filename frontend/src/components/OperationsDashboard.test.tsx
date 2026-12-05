import { render, screen, waitFor } from '@testing-library/react';
import userEvent from '@testing-library/user-event';
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest';
import { OperationsDashboard } from './OperationsDashboard';

class MockEventSource {
  onopen: ((ev: Event) => void) | null = null;
  onerror: ((ev: Event) => void) | null = null;
  constructor() {
    queueMicrotask(() => this.onopen?.(new Event('open')));
  }
  addEventListener() {}
  removeEventListener() {}
  close() {}
}

describe('OperationsDashboard', () => {
  beforeEach(() => {
    vi.stubGlobal('EventSource', MockEventSource);
  });

  afterEach(() => {
    vi.unstubAllGlobals();
    vi.restoreAllMocks();
  });

  it('renders Booking Conflicts, insufficient p95 message below 20 samples, and updates after 500-buyer load run', async () => {
    let runTriggered = false;
    const now = new Date().toISOString();
    const demoEventId = '22222222-2222-2222-2222-222222222222';

    vi.stubGlobal(
      'fetch',
      vi.fn(async (input: RequestInfo | URL, init?: RequestInit) => {
        const url = String(input);
        const method = init?.method ?? 'GET';

        if (url === '/api/events') {
          return new Response(
            JSON.stringify([
              {
                id: demoEventId,
                slug: 'single-seat-drop',
                name: 'Single Seat Drop',
                venue: 'Vault',
                eventType: 'SINGLE_SEAT_DEMO',
                startsAt: now,
                demoIsolated: false,
                counts: {
                  total: 1,
                  available: runTriggered ? 0 : 1,
                  held: 0,
                  booked: runTriggered ? 1 : 0,
                },
              },
            ]),
            { status: 200 }
          );
        }

        if (url === `/api/events/${demoEventId}`) {
          return new Response(
            JSON.stringify({
              id: demoEventId,
              slug: 'single-seat-drop',
              name: 'Single Seat Drop',
              venue: 'Vault',
              eventType: 'SINGLE_SEAT_DEMO',
              startsAt: now,
              demoIsolated: false,
              serverNow: now,
              counts: {
                total: 1,
                available: runTriggered ? 0 : 1,
                held: 0,
                booked: runTriggered ? 1 : 0,
              },
              seats: [
                {
                  id: 'seat-1',
                  eventId: demoEventId,
                  rowLabel: 'A',
                  seatNumber: 1,
                  seatCode: 'A1',
                  section: 'Vault',
                  priceCents: 25000,
                  status: runTriggered ? 'BOOKED' : 'AVAILABLE',
                  activeHoldId: null,
                  heldByBuyerId: null,
                  holdExpiresAt: null,
                },
              ],
            }),
            { status: 200 }
          );
        }

        if (url.startsWith('/api/ops/overview')) {
          return new Response(
            JSON.stringify({
              demoEnabled: true,
              replicaId: 'api-1',
              activeDemoEventId: demoEventId,
              serverNow: now,
              seatTotals: {
                total: 1,
                available: runTriggered ? 0 : 1,
                held: 0,
                booked: runTriggered ? 1 : 0,
              },
              holdMetrics: {
                attemptsTotal: runTriggered ? 500 : 3,
                successfulHolds: runTriggered ? 1 : 0,
                bookingConflicts: runTriggered ? 499 : 3,
                holdExpirations: 0,
                attemptRatePerSecond: runTriggered ? 50.0 : 0.3,
                sampleCount: runTriggered ? 500 : 3,
                avgLatencyMs: runTriggered ? 18.4 : 4.2,
                p95LatencyMs: runTriggered ? 42.7 : null,
                p95Ready: runTriggered,
                dbUpdateAvgMs: 2.1,
                dbUpdateP95Ms: runTriggered ? 6.5 : null,
              },
              checkoutPipeline: {
                pendingCheckouts: 0,
                confirmedBookings: runTriggered ? 1 : 0,
                failedPayments: 0,
                reversedPayments: 0,
                apiUnpublishedOutbox: 0,
                workerUnpublishedOutbox: 0,
                workerStatus: 'ACTIVE',
                workerProcessedPayments: runTriggered ? 1 : 0,
                workerDeduplicatedRequests: 0,
                workerReplayedResults: 0,
                lastResultEventId: runTriggered ? 'evt-1' : null,
              },
              recentActivity: [],
              recentKeyOutcomes: [],
              failedEvents: [],
              latestLoadRun: runTriggered
                ? {
                    runId: 'run-1',
                    eventId: demoEventId,
                    buyersRequested: 500,
                    attemptedRequests: 500,
                    successfulHolds: 1,
                    conflicts: 499,
                    errors: 0,
                    confirmedBookings: 1,
                    dbBookingCount: 1,
                    winnerBuyerId: 'buyer-1',
                    winnerCheckoutStatus: 'CONFIRMED',
                    ticketReference: 'DRP-11111111',
                    replicaCounts: { 'api-1': 250, 'api-2': 250 },
                    durationMs: 650,
                    p95LatencyMs: 42.7,
                    createdAt: now,
                  }
                : null,
              loadRunInProgress: false,
            }),
            { status: 200 }
          );
        }

        if (url === '/api/demo/load-run' && method === 'POST') {
          runTriggered = true;
          return new Response(
            JSON.stringify({
              runId: 'run-1',
              eventId: demoEventId,
              buyersRequested: 500,
              attemptedRequests: 500,
              successfulHolds: 1,
              conflicts: 499,
              errors: 0,
              confirmedBookings: 1,
              dbBookingCount: 1,
              winnerBuyerId: 'buyer-1',
              winnerCheckoutStatus: 'CONFIRMED',
              ticketReference: 'DRP-11111111',
              replicaCounts: { 'api-1': 250, 'api-2': 250 },
              durationMs: 650,
              p95LatencyMs: 42.7,
              createdAt: now,
            }),
            { status: 200 }
          );
        }

        return new Response('{}', { status: 404 });
      })
    );

    const user = userEvent.setup();
    render(<OperationsDashboard />);

    await waitFor(() => {
      expect(screen.getByTestId('metric-p95-latency')).toHaveTextContent('N/A (3/20)');
    });
    expect(screen.getByText('Booking Conflicts')).toBeInTheDocument();
    expect(screen.getByTestId('worker-status-badge')).toHaveTextContent('ACTIVE');

    await user.click(screen.getByRole('button', { name: /Run 500-Buyer Race/i }));

    await waitFor(() => {
      expect(screen.getByTestId('load-run-summary')).toHaveTextContent('499');
      expect(screen.getByTestId('load-run-summary')).toHaveTextContent('DRP-11111111');
      expect(screen.getByTestId('metric-p95-latency')).toHaveTextContent('42.7 ms');
    });
  });
});
