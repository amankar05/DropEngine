import type {
  BuyerSessionInfo,
  BuyerStateResponse,
  CheckoutAttemptResponse,
  EventDetail,
  EventSummary,
  HoldResponse,
  LoadRunResult,
  OpsOverview,
  PaymentMode,
} from '../types';

export class ApiClientError extends Error {
  status: number;
  code: string;

  constructor(status: number, code: string, message: string) {
    super(message);
    this.status = status;
    this.code = code;
  }
}

async function requestJson<T>(
  url: string,
  options: RequestInit = {},
  sessionToken?: string,
  idempotencyKey?: string
): Promise<{ data: T; replicaId: string | null }> {
  const headers = new Headers(options.headers);
  if (options.body && !headers.has('Content-Type')) {
    headers.set('Content-Type', 'application/json');
  }
  if (sessionToken) {
    headers.set('X-Buyer-Session', sessionToken);
  }
  if (idempotencyKey) {
    headers.set('Idempotency-Key', idempotencyKey);
  }

  const res = await fetch(url, { ...options, headers });
  const replicaId = res.headers.get('X-DropEngine-Replica');

  if (!res.ok) {
    let code = 'HTTP_' + res.status;
    let message = `Request failed (${res.status})`;
    try {
      const errBody = await res.json();
      if (errBody?.code) code = errBody.code;
      if (errBody?.message) message = errBody.message;
    } catch {
      // ignore non-JSON error body
    }
    throw new ApiClientError(res.status, code, message);
  }

  const data = (await res.json()) as T;
  return { data, replicaId };
}

export async function createSession(displayName?: string): Promise<BuyerSessionInfo> {
  const { data } = await requestJson<BuyerSessionInfo>('/api/sessions', {
    method: 'POST',
    body: JSON.stringify({ displayName: displayName ?? null, simulated: false }),
  });
  return data;
}

export async function getCurrentSession(token: string): Promise<BuyerSessionInfo> {
  const { data } = await requestJson<Omit<BuyerSessionInfo, 'sessionToken'>>(
    '/api/sessions/me',
    { method: 'GET' },
    token
  );
  return { ...data, sessionToken: token };
}

export async function listEvents(): Promise<EventSummary[]> {
  const { data } = await requestJson<EventSummary[]>('/api/events');
  return data;
}

export async function getEvent(eventId: string): Promise<{ event: EventDetail; replicaId: string | null }> {
  const { data, replicaId } = await requestJson<EventDetail>(`/api/events/${eventId}`);
  return { event: data, replicaId };
}

export async function createHold(
  eventId: string,
  seatId: string,
  token: string,
  idempotencyKey: string
): Promise<{ hold: HoldResponse; replicaId: string | null }> {
  const { data, replicaId } = await requestJson<HoldResponse>(
    `/api/events/${eventId}/holds`,
    {
      method: 'POST',
      body: JSON.stringify({ seatId }),
    },
    token,
    idempotencyKey
  );
  return { hold: data, replicaId };
}

export async function releaseHold(holdId: string, token: string): Promise<HoldResponse> {
  const { data } = await requestJson<HoldResponse>(
    `/api/holds/${holdId}`,
    { method: 'DELETE' },
    token
  );
  return data;
}

export async function startCheckout(
  holdId: string,
  paymentMode: PaymentMode,
  token: string,
  idempotencyKey: string
): Promise<{ attempt: CheckoutAttemptResponse; replicaId: string | null }> {
  const { data, replicaId } = await requestJson<CheckoutAttemptResponse>(
    `/api/holds/${holdId}/checkout`,
    {
      method: 'POST',
      body: JSON.stringify({ paymentMode }),
    },
    token,
    idempotencyKey
  );
  return { attempt: data, replicaId };
}

export async function getCheckoutAttempt(
  attemptId: string,
  token: string
): Promise<CheckoutAttemptResponse> {
  const { data } = await requestJson<CheckoutAttemptResponse>(
    `/api/checkout-attempts/${attemptId}`,
    { method: 'GET' },
    token
  );
  return data;
}

export async function getBuyerState(token: string): Promise<BuyerStateResponse> {
  const { data } = await requestJson<BuyerStateResponse>(
    '/api/buyers/me/state',
    { method: 'GET' },
    token
  );
  return data;
}

export async function getOpsOverview(eventId?: string): Promise<OpsOverview> {
  const query = eventId ? `?eventId=${encodeURIComponent(eventId)}` : '';
  const { data } = await requestJson<OpsOverview>(`/api/ops/overview${query}`);
  return data;
}

export async function runLoadSimulation(
  buyers: 100 | 500,
  eventId?: string
): Promise<LoadRunResult> {
  const { data } = await requestJson<LoadRunResult>('/api/demo/load-run', {
    method: 'POST',
    body: JSON.stringify({ buyers, eventId: eventId ?? null }),
  });
  return data;
}

export async function pauseWorker(): Promise<{ paused: boolean }> {
  const { data } = await requestJson<{ paused: boolean }>('/api/demo/worker/pause', {
    method: 'POST',
  });
  return data;
}

export async function resumeWorker(): Promise<{ paused: boolean }> {
  const { data } = await requestJson<{ paused: boolean }>('/api/demo/worker/resume', {
    method: 'POST',
  });
  return data;
}

export async function replayLastPayment(): Promise<{
  replayed: boolean;
  eventId: string | null;
  message: string;
}> {
  const { data } = await requestJson<{
    replayed: boolean;
    eventId: string | null;
    message: string;
  }>('/api/demo/worker/replay-last-payment', {
    method: 'POST',
  });
  return data;
}

export async function startFreshDemoRun(): Promise<EventSummary> {
  const { data } = await requestJson<EventSummary>('/api/demo/fresh-run', {
    method: 'POST',
  });
  return data;
}
