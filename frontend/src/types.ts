export type SeatStatus = 'AVAILABLE' | 'HELD' | 'BOOKED';
export type CheckoutStatus = 'PENDING' | 'CONFIRMED' | 'FAILED' | 'EXPIRED';
export type PaymentMode = 'SUCCEED' | 'FAIL';
export type StreamConnectionState = 'connecting' | 'connected' | 'reconnecting';

export interface BuyerSessionInfo {
  buyerId: string;
  sessionToken: string;
  displayName: string;
  simulated: boolean;
  createdAt: string;
}

export interface SeatCounts {
  total: number;
  available: number;
  held: number;
  booked: number;
}

export interface EventSummary {
  id: string;
  slug: string;
  name: string;
  venue: string;
  eventType: 'CONCERT' | 'SINGLE_SEAT_DEMO';
  startsAt: string;
  demoIsolated: boolean;
  counts: SeatCounts;
}

export interface SeatDto {
  id: string;
  eventId: string;
  rowLabel: string;
  seatNumber: number;
  seatCode: string;
  section: string;
  priceCents: number;
  status: SeatStatus;
  activeHoldId: string | null;
  heldByBuyerId: string | null;
  holdExpiresAt: string | null;
}

export interface EventDetail {
  id: string;
  slug: string;
  name: string;
  venue: string;
  eventType: 'CONCERT' | 'SINGLE_SEAT_DEMO';
  startsAt: string;
  demoIsolated: boolean;
  serverNow: string;
  counts: SeatCounts;
  seats: SeatDto[];
}

export interface HoldResponse {
  holdId: string;
  eventId: string;
  seatId: string;
  seatCode: string;
  section: string;
  priceCents: number;
  buyerId: string;
  status: 'ACTIVE' | 'CONFIRMED' | 'EXPIRED' | 'RELEASED' | 'SUPERSEDED';
  expiresAt: string;
  serverNow: string;
}

export interface CheckoutAttemptResponse {
  attemptId: string;
  holdId: string;
  eventId: string;
  seatId: string;
  seatCode: string;
  buyerId: string;
  amountCents: number;
  paymentMode: PaymentMode;
  status: CheckoutStatus;
  failureReason: string | null;
  paymentReference: string | null;
  reversalRecorded: boolean;
  reversalReference: string | null;
  reversalReason: string | null;
  bookingId: string | null;
  ticketReference: string | null;
  holdExpiresAt: string;
  serverNow: string;
  createdAt: string;
  completedAt: string | null;
}

export interface BuyerStateResponse {
  buyerId: string;
  displayName: string;
  serverNow: string;
  activeHolds: HoldResponse[];
  recentCheckouts: CheckoutAttemptResponse[];
}

export interface LiveEventMessage {
  type: string;
  eventId: string | null;
  seatId: string | null;
  seatCode: string | null;
  seatStatus: SeatStatus | null;
  activeHoldId: string | null;
  heldByBuyerId: string | null;
  holdExpiresAt: string | null;
  checkoutAttemptId: string | null;
  checkoutStatus: CheckoutStatus | null;
  ticketReference: string | null;
  message: string | null;
  replicaId: string | null;
  serverNow: string | null;
}

export interface DomainActivityItem {
  id: number;
  activityType: string;
  eventId: string | null;
  seatCode: string | null;
  buyerId: string | null;
  holdId: string | null;
  checkoutAttemptId: string | null;
  replicaId: string;
  message: string;
  createdAt: string;
}

export interface FailedEventItem {
  id: string;
  source: 'API' | 'WORKER';
  eventId: string | null;
  topic: string;
  eventType: string;
  attempts: number;
  errorMessage: string;
  status: string;
  lastFailedAt: string;
}

export interface LoadRunResult {
  runId: string;
  eventId: string;
  buyersRequested: number;
  attemptedRequests: number;
  successfulHolds: number;
  conflicts: number;
  errors: number;
  confirmedBookings: number;
  dbBookingCount: number;
  winnerBuyerId: string | null;
  winnerCheckoutStatus: string | null;
  ticketReference: string | null;
  replicaCounts: Record<string, number>;
  durationMs: number;
  p95LatencyMs: number | null;
  createdAt: string;
}

export interface OpsOverview {
  demoEnabled: boolean;
  replicaId: string;
  activeDemoEventId: string;
  serverNow: string;
  seatTotals: SeatCounts;
  holdMetrics: {
    attemptsTotal: number;
    successfulHolds: number;
    bookingConflicts: number;
    holdExpirations: number;
    attemptRatePerSecond: number;
    sampleCount: number;
    avgLatencyMs: number | null;
    p95LatencyMs: number | null;
    p95Ready: boolean;
    dbUpdateAvgMs: number | null;
    dbUpdateP95Ms: number | null;
  };
  checkoutPipeline: {
    pendingCheckouts: number;
    confirmedBookings: number;
    failedPayments: number;
    reversedPayments: number;
    apiUnpublishedOutbox: number;
    workerUnpublishedOutbox: number;
    workerStatus: 'ACTIVE' | 'PAUSED' | 'UNREACHABLE';
    workerProcessedPayments: number;
    workerDeduplicatedRequests: number;
    workerReplayedResults: number;
    lastResultEventId: string | null;
  };
  recentActivity: DomainActivityItem[];
  recentKeyOutcomes: DomainActivityItem[];
  failedEvents: FailedEventItem[];
  latestLoadRun: LoadRunResult | null;
  loadRunInProgress: boolean;
}
