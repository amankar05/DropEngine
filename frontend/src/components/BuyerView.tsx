import { useCallback, useEffect, useMemo, useRef, useState } from 'react';
import {
  AlertCircle,
  Calendar,
  ExternalLink,
  RefreshCw,
  SplitSquareHorizontal,
  Wifi,
  WifiOff,
} from 'lucide-react';
import {
  ApiClientError,
  createHold,
  createSession,
  getBuyerState,
  getCheckoutAttempt,
  getCurrentSession,
  getEvent,
  listEvents,
  releaseHold,
  startCheckout,
} from '../api/client';
import { useEventStream } from '../hooks/useEventStream';
import type {
  BuyerSessionInfo,
  CheckoutAttemptResponse,
  EventDetail,
  EventSummary,
  HoldResponse,
  LiveEventMessage,
  PaymentMode,
  SeatDto,
  StreamConnectionState,
} from '../types';
import { CheckoutSidebar } from './CheckoutSidebar';
import { SeatMap } from './SeatMap';

interface BuyerPaneProps {
  storageKey: string;
  paneLabel: string;
  selectedEventId: string | null;
  events: EventSummary[];
  onSelectEvent: (eventId: string) => void;
  onStatusChange?: (state: StreamConnectionState, replicaId: string | null) => void;
}

function BuyerPane({
  storageKey,
  paneLabel,
  selectedEventId,
  events,
  onSelectEvent,
  onStatusChange,
}: BuyerPaneProps) {
  const [session, setSession] = useState<BuyerSessionInfo | null>(null);
  const [eventDetail, setEventDetail] = useState<EventDetail | null>(null);
  const [clockOffsetMs, setClockOffsetMs] = useState<number>(0);
  const [activeHold, setActiveHold] = useState<HoldResponse | null>(null);
  const [checkoutAttempt, setCheckoutAttempt] = useState<CheckoutAttemptResponse | null>(null);
  const [selectedSeatId, setSelectedSeatId] = useState<string | null>(null);
  const [busySeatId, setBusySeatId] = useState<string | null>(null);
  const [isSubmittingCheckout, setIsSubmittingCheckout] = useState(false);
  const [isReleasingHold, setIsReleasingHold] = useState(false);
  const [bannerError, setBannerError] = useState<string | null>(null);
  const [lastReplicaId, setLastReplicaId] = useState<string | null>(null);

  const checkoutIdemRef = useRef<{ holdId: string; mode: PaymentMode; key: string } | null>(null);

  const ensureSession = useCallback(async (forceNew = false) => {
    const existingRaw = !forceNew ? window.sessionStorage.getItem(storageKey) : null;
    if (existingRaw) {
      try {
        const parsed = JSON.parse(existingRaw) as BuyerSessionInfo;
        const verified = await getCurrentSession(parsed.sessionToken);
        setSession(verified);
        return verified;
      } catch {
        window.sessionStorage.removeItem(storageKey);
      }
    }
    const issued = await createSession(paneLabel);
    window.sessionStorage.setItem(storageKey, JSON.stringify(issued));
    setSession(issued);
    setActiveHold(null);
    setCheckoutAttempt(null);
    return issued;
  }, [storageKey, paneLabel]);

  const refreshSnapshot = useCallback(
    async (targetEventId: string, buyerToken?: string) => {
      try {
        const { event, replicaId } = await getEvent(targetEventId);
        setEventDetail(event);
        setLastReplicaId(replicaId);
        if (event.serverNow) {
          setClockOffsetMs(new Date(event.serverNow).getTime() - Date.now());
        }
        if (buyerToken) {
          const state = await getBuyerState(buyerToken);
          const matchingHold =
            state.activeHolds.find((h) => h.eventId === targetEventId && h.status === 'ACTIVE') ??
            null;
          setActiveHold(matchingHold);
          const matchingAttempt =
            state.recentCheckouts.find((c) => c.eventId === targetEventId) ?? null;
          setCheckoutAttempt(matchingAttempt);
        }
      } catch (err) {
        if (err instanceof ApiClientError) {
          setBannerError(err.message);
        }
      }
    },
    []
  );

  useEffect(() => {
    void ensureSession(false);
  }, [ensureSession]);

  useEffect(() => {
    if (!selectedEventId) return;
    void refreshSnapshot(selectedEventId, session?.sessionToken);
  }, [selectedEventId, session?.sessionToken, refreshSnapshot]);

  // Fallback light poll ONLY while checkoutAttempt is actively PENDING (in case SSE missed an event)
  useEffect(() => {
    if (!checkoutAttempt || checkoutAttempt.status !== 'PENDING' || !session) {
      return;
    }
    const timer = window.setInterval(async () => {
      try {
        const updated = await getCheckoutAttempt(checkoutAttempt.attemptId, session.sessionToken);
        setCheckoutAttempt(updated);
        if (updated.serverNow) {
          setClockOffsetMs(new Date(updated.serverNow).getTime() - Date.now());
        }
        if (updated.status !== 'PENDING' && selectedEventId) {
          void refreshSnapshot(selectedEventId, session.sessionToken);
        }
      } catch {
        // ignore transient poll error
      }
    }, 1000);
    return () => window.clearInterval(timer);
  }, [checkoutAttempt, session, selectedEventId, refreshSnapshot]);

  const handleStreamMessage = useCallback(
    (msg: LiveEventMessage) => {
      if (msg.replicaId) {
        setLastReplicaId(msg.replicaId);
      }
      if (msg.serverNow) {
        setClockOffsetMs(new Date(msg.serverNow).getTime() - Date.now());
      }
      if (!selectedEventId || msg.eventId !== selectedEventId) {
        return;
      }

      if (msg.seatId && msg.seatStatus) {
        setEventDetail((prev) => {
          if (!prev) return prev;
          const nextSeats = prev.seats.map((seat) =>
            seat.id === msg.seatId
              ? {
                  ...seat,
                  status: msg.seatStatus!,
                  activeHoldId: msg.activeHoldId,
                  heldByBuyerId: msg.heldByBuyerId,
                  holdExpiresAt: msg.holdExpiresAt,
                }
              : seat
          );
          const available = nextSeats.filter((s) => s.status === 'AVAILABLE').length;
          const held = nextSeats.filter((s) => s.status === 'HELD').length;
          const booked = nextSeats.filter((s) => s.status === 'BOOKED').length;
          return {
            ...prev,
            seats: nextSeats,
            counts: { total: nextSeats.length, available, held, booked },
          };
        });
      }

      if (msg.type === 'HOLD_EXPIRED' || msg.type === 'SEAT_RELEASED') {
        if (
          activeHold &&
          msg.seatId === activeHold.seatId &&
          msg.activeHoldId !== activeHold.holdId
        ) {
          setActiveHold(null);
        }
      }

      if (
        msg.checkoutAttemptId &&
        checkoutAttempt &&
        msg.checkoutAttemptId === checkoutAttempt.attemptId &&
        session
      ) {
        void getCheckoutAttempt(msg.checkoutAttemptId, session.sessionToken).then((updated) => {
          setCheckoutAttempt(updated);
          if (updated.status === 'CONFIRMED') {
            setActiveHold(null);
          }
        });
      }
    },
    [selectedEventId, activeHold, checkoutAttempt, session]
  );

  const handleReconnect = useCallback(() => {
    if (selectedEventId) {
      void refreshSnapshot(selectedEventId, session?.sessionToken);
    }
  }, [selectedEventId, session?.sessionToken, refreshSnapshot]);

  const streamUrl = selectedEventId ? `/api/events/${selectedEventId}/stream` : null;
  const connectionState = useEventStream({
    streamUrl,
    onMessage: handleStreamMessage,
    onReconnect: handleReconnect,
  });

  useEffect(() => {
    onStatusChange?.(connectionState, lastReplicaId);
  }, [connectionState, lastReplicaId, onStatusChange]);

  const handleSelectSeat = async (seat: SeatDto) => {
    if (!selectedEventId) return;
    setBannerError(null);
    setSelectedSeatId(seat.id);

    const activeSession = session ?? (await ensureSession(false));
    setBusySeatId(seat.id);
    try {
      const idempotencyKey = crypto.randomUUID();
      const { hold, replicaId } = await createHold(
        selectedEventId,
        seat.id,
        activeSession.sessionToken,
        idempotencyKey
      );
      setLastReplicaId(replicaId);
      setClockOffsetMs(new Date(hold.serverNow).getTime() - Date.now());
      setActiveHold(hold);
      setCheckoutAttempt(null);
      checkoutIdemRef.current = null;
      await refreshSnapshot(selectedEventId, activeSession.sessionToken);
    } catch (err) {
      if (err instanceof ApiClientError) {
        setBannerError(
          err.status === 409 ? `Booking Conflict (HTTP 409): ${err.message}` : err.message
        );
      } else {
        setBannerError('Unable to reach DropEngine API');
      }
      await refreshSnapshot(selectedEventId, activeSession.sessionToken);
    } finally {
      setBusySeatId(null);
    }
  };

  const handleStartCheckout = async (mode: PaymentMode) => {
    if (!activeHold || !session) return;
    setBannerError(null);
    setIsSubmittingCheckout(true);
    try {
      if (
        !checkoutIdemRef.current ||
        checkoutIdemRef.current.holdId !== activeHold.holdId ||
        checkoutIdemRef.current.mode !== mode ||
        checkoutAttempt?.status === 'FAILED'
      ) {
        checkoutIdemRef.current = {
          holdId: activeHold.holdId,
          mode,
          key: crypto.randomUUID(),
        };
      }
      const { attempt, replicaId } = await startCheckout(
        activeHold.holdId,
        mode,
        session.sessionToken,
        checkoutIdemRef.current.key
      );
      setLastReplicaId(replicaId);
      setClockOffsetMs(new Date(attempt.serverNow).getTime() - Date.now());
      setCheckoutAttempt(attempt);
    } catch (err) {
      if (err instanceof ApiClientError) {
        setBannerError(err.message);
      }
      if (selectedEventId) {
        await refreshSnapshot(selectedEventId, session.sessionToken);
      }
    } finally {
      setIsSubmittingCheckout(false);
    }
  };

  const handleReleaseHold = async () => {
    if (!activeHold || !session || !selectedEventId) return;
    setIsReleasingHold(true);
    setBannerError(null);
    try {
      await releaseHold(activeHold.holdId, session.sessionToken);
      setActiveHold(null);
      setCheckoutAttempt(null);
      await refreshSnapshot(selectedEventId, session.sessionToken);
    } catch (err) {
      if (err instanceof ApiClientError) {
        setBannerError(err.message);
      }
    } finally {
      setIsReleasingHold(false);
    }
  };

  const handleCountdownExpired = useCallback(() => {
    if (selectedEventId && session) {
      void refreshSnapshot(selectedEventId, session.sessionToken);
    }
  }, [selectedEventId, session, refreshSnapshot]);

  const currentSummary = useMemo(
    () => events.find((e) => e.id === selectedEventId) ?? null,
    [events, selectedEventId]
  );

  return (
    <div className="space-y-4">
      <div className="flex flex-wrap items-center justify-between gap-3 rounded-2xl border border-slate-800 bg-slate-900/70 px-4 py-3">
        <div className="flex flex-wrap items-center gap-3">
          <div className="flex items-center gap-2 text-xs font-medium text-slate-300">
            <Calendar className="h-4 w-4 text-indigo-400" />
            <label htmlFor={`event-select-${storageKey}`} className="sr-only">
              Select event
            </label>
            <select
              id={`event-select-${storageKey}`}
              value={selectedEventId ?? ''}
              onChange={(e) => onSelectEvent(e.target.value)}
              className="rounded-lg border border-slate-700 bg-slate-950 px-3 py-1.5 text-sm font-medium text-white focus:border-indigo-400 focus:outline-none"
            >
              {events.map((ev) => (
                <option key={ev.id} value={ev.id}>
                  {ev.name} ({ev.counts.available}/{ev.counts.total} avail)
                </option>
              ))}
            </select>
          </div>
          {currentSummary && (
            <span className="text-xs text-slate-400">{currentSummary.venue}</span>
          )}
        </div>

        <div className="flex flex-wrap items-center gap-2">
          <span
            className={`inline-flex items-center gap-1.5 rounded-full px-2.5 py-1 text-xs font-medium ${
              connectionState === 'connected'
                ? 'bg-emerald-500/15 text-emerald-300'
                : 'bg-amber-500/15 text-amber-300'
            }`}
          >
            {connectionState === 'connected' ? (
              <Wifi className="h-3.5 w-3.5" />
            ) : (
              <WifiOff className="h-3.5 w-3.5" />
            )}
            {connectionState === 'connected' ? 'SSE Live' : 'SSE Reconnecting'}
          </span>

          {lastReplicaId && (
            <span className="rounded-full border border-slate-700 bg-slate-950 px-2.5 py-1 font-mono text-[11px] text-slate-400">
              {lastReplicaId}
            </span>
          )}

          <button
            type="button"
            onClick={() => void ensureSession(true)}
            className="inline-flex items-center gap-1 rounded-lg border border-slate-700 bg-slate-800 px-2.5 py-1 text-xs font-medium text-slate-200 hover:bg-slate-700"
          >
            <RefreshCw className="h-3.5 w-3.5" />
            New Session
          </button>
        </div>
      </div>

      {bannerError && (
        <div
          role="alert"
          className="flex items-center justify-between gap-3 rounded-xl border border-rose-500/40 bg-rose-500/15 px-4 py-3 text-sm text-rose-200"
        >
          <div className="flex items-center gap-2">
            <AlertCircle className="h-4 w-4 shrink-0 text-rose-400" />
            <span>{bannerError}</span>
          </div>
          <button
            type="button"
            onClick={() => setBannerError(null)}
            className="text-xs font-semibold text-rose-300 hover:text-white"
          >
            Dismiss
          </button>
        </div>
      )}

      {eventDetail ? (
        <div className="grid gap-6 lg:grid-cols-[1fr_360px]">
          <SeatMap
            seats={eventDetail.seats}
            currentBuyerId={session?.buyerId ?? null}
            selectedSeatId={selectedSeatId}
            busySeatId={busySeatId}
            onSelectSeat={handleSelectSeat}
          />
          <CheckoutSidebar
            session={session}
            activeHold={activeHold}
            checkoutAttempt={checkoutAttempt}
            clockOffsetMs={clockOffsetMs}
            isSubmittingCheckout={isSubmittingCheckout}
            isReleasingHold={isReleasingHold}
            onStartCheckout={handleStartCheckout}
            onReleaseHold={handleReleaseHold}
            onCountdownExpired={handleCountdownExpired}
          />
        </div>
      ) : (
        <div className="rounded-2xl border border-slate-800 bg-slate-900/50 p-12 text-center text-sm text-slate-400">
          Loading event seat map...
        </div>
      )}
    </div>
  );
}

interface BuyerViewProps {
  onStatusChange?: (state: StreamConnectionState, replicaId: string | null) => void;
}

export function BuyerView({ onStatusChange }: BuyerViewProps) {
  const [events, setEvents] = useState<EventSummary[]>([]);
  const [selectedEventId, setSelectedEventId] = useState<string | null>(null);
  const [dualMode, setDualMode] = useState(false);

  const loadCatalog = useCallback(async () => {
    const items = await listEvents();
    setEvents(items);
    setSelectedEventId((prev) => prev ?? items[0]?.id ?? null);
  }, []);

  useEffect(() => {
    void loadCatalog();
  }, [loadCatalog]);

  const handleGlobalEvent = useCallback(
    (msg: LiveEventMessage) => {
      if (msg.type === 'DEMO_EVENT_CREATED') {
        void loadCatalog();
      }
    },
    [loadCatalog]
  );

  useEventStream({
    streamUrl: '/api/ops/stream',
    onMessage: handleGlobalEvent,
    onReconnect: () => {
      void loadCatalog();
    },
  });

  return (
    <div className="space-y-4">
      <div className="flex flex-wrap items-center justify-between gap-3">
        <div>
          <h1 className="text-xl font-bold text-white">Event Ticket Reservations</h1>
          <p className="text-sm text-slate-400">
            PostgreSQL-backed seat ownership with 2-minute holds, idempotent APIs, and live SSE updates.
          </p>
        </div>

        <div className="flex flex-wrap items-center gap-2">
          <button
            type="button"
            onClick={() => setDualMode((v) => !v)}
            className={`inline-flex items-center gap-1.5 rounded-xl border px-3 py-2 text-xs font-semibold transition ${
              dualMode
                ? 'border-indigo-400 bg-indigo-500/20 text-indigo-200'
                : 'border-slate-700 bg-slate-900 text-slate-300 hover:bg-slate-800'
            }`}
          >
            <SplitSquareHorizontal className="h-4 w-4" />
            {dualMode ? 'Single Buyer View' : 'Dual-Buyer Split View'}
          </button>

          <a
            href="/?freshTab=1"
            target="_blank"
            rel="noopener noreferrer"
            className="inline-flex items-center gap-1.5 rounded-xl border border-slate-700 bg-slate-900 px-3 py-2 text-xs font-semibold text-slate-300 hover:bg-slate-800"
          >
            <ExternalLink className="h-4 w-4" />
            Open 2nd Tab Session
          </a>
        </div>
      </div>

      {dualMode ? (
        <div className="grid gap-6 xl:grid-cols-2">
          <div className="rounded-2xl border border-indigo-500/30 bg-slate-950/50 p-3">
            <div className="mb-2 text-xs font-semibold uppercase tracking-wider text-indigo-300">
              Independent Session A
            </div>
            <BuyerPane
              storageKey="dropengine_session_primary"
              paneLabel="Buyer-A"
              selectedEventId={selectedEventId}
              events={events}
              onSelectEvent={setSelectedEventId}
              onStatusChange={onStatusChange}
            />
          </div>
          <div className="rounded-2xl border border-amber-500/30 bg-slate-950/50 p-3">
            <div className="mb-2 text-xs font-semibold uppercase tracking-wider text-amber-300">
              Independent Session B
            </div>
            <BuyerPane
              storageKey="dropengine_session_secondary"
              paneLabel="Buyer-B"
              selectedEventId={selectedEventId}
              events={events}
              onSelectEvent={setSelectedEventId}
            />
          </div>
        </div>
      ) : (
        <BuyerPane
          storageKey="dropengine_session_primary"
          paneLabel="Buyer-A"
          selectedEventId={selectedEventId}
          events={events}
          onSelectEvent={setSelectedEventId}
          onStatusChange={onStatusChange}
        />
      )}
    </div>
  );
}
