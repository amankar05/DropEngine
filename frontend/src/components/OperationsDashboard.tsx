import { useCallback, useEffect, useState } from 'react';
import {
  Activity,
  AlertOctagon,
  AlertTriangle,
  CheckCircle2,
  Clock,
  Cpu,
  Database,
  Flame,
  Pause,
  Play,
  RefreshCw,
  RotateCcw,
  Server,
  ShieldCheck,
  Sparkles,
  Wifi,
  WifiOff,
} from 'lucide-react';
import {
  ApiClientError,
  getEvent,
  getOpsOverview,
  listEvents,
  pauseWorker,
  replayLastPayment,
  resumeWorker,
  runLoadSimulation,
  startFreshDemoRun,
} from '../api/client';
import { useEventStream } from '../hooks/useEventStream';
import type { EventDetail, EventSummary, LiveEventMessage, OpsOverview } from '../types';

export function OperationsDashboard() {
  const [events, setEvents] = useState<EventSummary[]>([]);
  const [heatmapEventId, setHeatmapEventId] = useState<string | null>(null);
  const [heatmapDetail, setHeatmapDetail] = useState<EventDetail | null>(null);
  const [overview, setOverview] = useState<OpsOverview | null>(null);
  const [busyAction, setBusyAction] = useState<string | null>(null);
  const [feedback, setFeedback] = useState<{ kind: 'success' | 'error'; text: string } | null>(
    null
  );

  const loadDashboard = useCallback(
    async (preferredEventId?: string) => {
      const [evList, ops] = await Promise.all([
        listEvents(),
        getOpsOverview(preferredEventId ?? heatmapEventId ?? undefined),
      ]);
      setEvents(evList);
      setOverview(ops);

      const targetId =
        preferredEventId ??
        heatmapEventId ??
        evList.find((e) => e.eventType === 'CONCERT')?.id ??
        ops.activeDemoEventId ??
        evList[0]?.id ??
        null;

      if (targetId) {
        setHeatmapEventId(targetId);
        const { event } = await getEvent(targetId);
        setHeatmapDetail(event);
      }
    },
    [heatmapEventId]
  );

  useEffect(() => {
    void loadDashboard();
  }, [loadDashboard]);

  // Light 3s background refresh for rates/outbox/worker state even when idle
  useEffect(() => {
    const timer = window.setInterval(() => {
      void getOpsOverview(heatmapEventId ?? undefined).then(setOverview).catch(() => {});
    }, 3000);
    return () => window.clearInterval(timer);
  }, [heatmapEventId]);

  const handleLiveMessage = useCallback(
    (msg: LiveEventMessage) => {
      if (msg.type === 'DEMO_EVENT_CREATED' && msg.eventId) {
        void loadDashboard(msg.eventId);
        return;
      }
      if (heatmapEventId && msg.eventId === heatmapEventId && msg.seatId && msg.seatStatus) {
        setHeatmapDetail((prev) => {
          if (!prev) return prev;
          const nextSeats = prev.seats.map((s) =>
            s.id === msg.seatId
              ? {
                  ...s,
                  status: msg.seatStatus!,
                  activeHoldId: msg.activeHoldId,
                  heldByBuyerId: msg.heldByBuyerId,
                  holdExpiresAt: msg.holdExpiresAt,
                }
              : s
          );
          return {
            ...prev,
            seats: nextSeats,
            counts: {
              total: nextSeats.length,
              available: nextSeats.filter((s) => s.status === 'AVAILABLE').length,
              held: nextSeats.filter((s) => s.status === 'HELD').length,
              booked: nextSeats.filter((s) => s.status === 'BOOKED').length,
            },
          };
        });
      }
      void getOpsOverview(heatmapEventId ?? undefined).then(setOverview).catch(() => {});
    },
    [heatmapEventId, loadDashboard]
  );

  const streamState = useEventStream({
    streamUrl: '/api/ops/stream',
    onMessage: handleLiveMessage,
    onReconnect: () => {
      void loadDashboard();
    },
  });

  const handleLoadRun = async (buyers: 100 | 500) => {
    setBusyAction(`load-${buyers}`);
    setFeedback(null);
    try {
      const targetDemoId = overview?.activeDemoEventId ?? undefined;
      const res = await runLoadSimulation(buyers, targetDemoId);
      setHeatmapEventId(res.eventId);
      await loadDashboard(res.eventId);
      setFeedback({
        kind: res.errors === 0 ? 'success' : 'error',
        text: `${buyers}-buyer race finished in ${res.durationMs}ms: ${res.successfulHolds} hold, ${res.conflicts} booking conflicts, ${res.errors} errors, ${res.confirmedBookings} confirmed booking (DB invariant count = ${res.dbBookingCount}).`,
      });
    } catch (err) {
      setFeedback({
        kind: 'error',
        text: err instanceof ApiClientError ? err.message : 'Load simulation failed',
      });
    } finally {
      setBusyAction(null);
    }
  };

  const handleToggleWorker = async () => {
    if (!overview) return;
    const isPaused = overview.checkoutPipeline.workerStatus === 'PAUSED';
    setBusyAction('worker-toggle');
    setFeedback(null);
    try {
      if (isPaused) {
        await resumeWorker();
        setFeedback({ kind: 'success', text: 'Payment worker resumed.' });
      } else {
        await pauseWorker();
        setFeedback({
          kind: 'success',
          text: 'Payment worker paused. New checkouts will stay PENDING until resumed.',
        });
      }
      await loadDashboard();
    } catch (err) {
      setFeedback({
        kind: 'error',
        text: err instanceof ApiClientError ? err.message : 'Failed to toggle worker state',
      });
    } finally {
      setBusyAction(null);
    }
  };

  const handleReplayLast = async () => {
    setBusyAction('replay');
    setFeedback(null);
    try {
      const res = await replayLastPayment();
      await loadDashboard();
      setFeedback({
        kind: res.replayed ? 'success' : 'error',
        text: res.message,
      });
    } catch (err) {
      setFeedback({
        kind: 'error',
        text: err instanceof ApiClientError ? err.message : 'Failed to replay payment result',
      });
    } finally {
      setBusyAction(null);
    }
  };

  const handleFreshRun = async () => {
    setBusyAction('fresh');
    setFeedback(null);
    try {
      const created = await startFreshDemoRun();
      setHeatmapEventId(created.id);
      await loadDashboard(created.id);
      setFeedback({
        kind: 'success',
        text: `Seeded isolated single-seat event: ${created.name}`,
      });
    } catch (err) {
      setFeedback({
        kind: 'error',
        text: err instanceof ApiClientError ? err.message : 'Failed to create fresh demo run',
      });
    } finally {
      setBusyAction(null);
    }
  };

  if (!overview) {
    return (
      <div className="rounded-2xl border border-slate-800 bg-slate-900/60 p-12 text-center text-sm text-slate-400">
        Loading live operations metrics...
      </div>
    );
  }

  const { holdMetrics, checkoutPipeline, latestLoadRun } = overview;

  return (
    <div className="space-y-6">
      {/* Header & Stream Status */}
      <div className="flex flex-wrap items-center justify-between gap-3">
        <div>
          <h1 className="text-xl font-bold text-white">Live Operations Dashboard</h1>
          <p className="text-sm text-slate-400">
            Real-time database invariants, outbox relay lag, worker health, and concurrency controls.
          </p>
        </div>

        <div className="flex items-center gap-2">
          <span
            className={`inline-flex items-center gap-1.5 rounded-full px-3 py-1 text-xs font-medium ${
              streamState === 'connected'
                ? 'bg-emerald-500/15 text-emerald-300'
                : 'bg-amber-500/15 text-amber-300'
            }`}
          >
            {streamState === 'connected' ? (
              <Wifi className="h-3.5 w-3.5" />
            ) : (
              <WifiOff className="h-3.5 w-3.5" />
            )}
            {streamState === 'connected' ? 'Ops SSE Connected' : 'SSE Reconnecting'}
          </span>
          <button
            type="button"
            onClick={() => void loadDashboard()}
            className="inline-flex items-center gap-1.5 rounded-xl border border-slate-700 bg-slate-900 px-3 py-1.5 text-xs font-semibold text-slate-200 hover:bg-slate-800"
          >
            <RefreshCw className="h-3.5 w-3.5" />
            Refresh
          </button>
        </div>
      </div>

      {/* Demo Controls Panel */}
      <section className="rounded-2xl border border-indigo-500/30 bg-slate-900/80 p-5 shadow-xl">
        <div className="mb-4 flex flex-wrap items-center justify-between gap-2">
          <div className="flex items-center gap-2">
            <Flame className="h-5 w-5 text-indigo-400" />
            <h2 className="text-base font-semibold text-white">Demo Controls</h2>
            <span className="rounded bg-indigo-500/15 px-2 py-0.5 text-[11px] font-semibold text-indigo-300">
              {overview.demoEnabled ? 'demo profile active' : 'demo profile disabled'}
            </span>
          </div>
          {overview.activeDemoEventId && (
            <span className="font-mono text-xs text-slate-400">
              Demo Event: {overview.activeDemoEventId}
            </span>
          )}
        </div>

        {overview.demoEnabled ? (
          <div className="flex flex-wrap gap-2.5">
            <button
              type="button"
              disabled={busyAction !== null || overview.loadRunInProgress}
              onClick={() => void handleLoadRun(100)}
              className="inline-flex items-center gap-2 rounded-xl bg-indigo-500 px-4 py-2 text-xs font-semibold text-white hover:bg-indigo-400 disabled:opacity-50"
            >
              <Activity className="h-4 w-4" />
              Run 100-Buyer Race
            </button>

            <button
              type="button"
              disabled={busyAction !== null || overview.loadRunInProgress}
              onClick={() => void handleLoadRun(500)}
              className="inline-flex items-center gap-2 rounded-xl bg-violet-600 px-4 py-2 text-xs font-semibold text-white hover:bg-violet-500 disabled:opacity-50"
            >
              <Activity className="h-4 w-4" />
              Run 500-Buyer Race
            </button>

            <button
              type="button"
              disabled={busyAction !== null || checkoutPipeline.workerStatus === 'UNREACHABLE'}
              onClick={() => void handleToggleWorker()}
              className={`inline-flex items-center gap-2 rounded-xl border px-4 py-2 text-xs font-semibold transition disabled:opacity-50 ${
                checkoutPipeline.workerStatus === 'PAUSED'
                  ? 'border-emerald-500/50 bg-emerald-500/20 text-emerald-200 hover:bg-emerald-500/30'
                  : 'border-amber-500/50 bg-amber-500/20 text-amber-200 hover:bg-amber-500/30'
              }`}
            >
              {checkoutPipeline.workerStatus === 'PAUSED' ? (
                <>
                  <Play className="h-4 w-4" />
                  Resume Worker
                </>
              ) : (
                <>
                  <Pause className="h-4 w-4" />
                  Pause Worker
                </>
              )}
            </button>

            <button
              type="button"
              disabled={busyAction !== null || !checkoutPipeline.lastResultEventId}
              onClick={() => void handleReplayLast()}
              className="inline-flex items-center gap-2 rounded-xl border border-slate-700 bg-slate-800 px-4 py-2 text-xs font-semibold text-slate-200 hover:bg-slate-700 disabled:opacity-50"
            >
              <RotateCcw className="h-4 w-4" />
              Replay Last Payment Result
            </button>

            <button
              type="button"
              disabled={busyAction !== null}
              onClick={() => void handleFreshRun()}
              className="inline-flex items-center gap-2 rounded-xl border border-sky-500/40 bg-sky-500/15 px-4 py-2 text-xs font-semibold text-sky-200 hover:bg-sky-500/25 disabled:opacity-50"
            >
              <Sparkles className="h-4 w-4" />
              Start Fresh Demo Run
            </button>
          </div>
        ) : (
          <p className="text-xs text-slate-400">
            Start the API and Worker with <code className="text-slate-200">SPRING_PROFILES_ACTIVE=demo</code> to enable built-in load and recovery controls.
          </p>
        )}

        {feedback && (
          <div
            role="status"
            className={`mt-3 rounded-xl border px-3.5 py-2.5 text-xs ${
              feedback.kind === 'success'
                ? 'border-emerald-500/40 bg-emerald-500/15 text-emerald-200'
                : 'border-rose-500/40 bg-rose-500/15 text-rose-200'
            }`}
          >
            {feedback.text}
          </div>
        )}
      </section>

      {/* Primary Metrics Grid */}
      <section className="grid gap-4 sm:grid-cols-2 lg:grid-cols-4">
        <div className="rounded-2xl border border-slate-800 bg-slate-900/70 p-4">
          <div className="text-xs font-medium text-slate-400">Hold Attempt Rate</div>
          <div className="mt-1 flex items-baseline gap-2">
            <span className="font-mono text-2xl font-bold text-white">
              {holdMetrics.attemptRatePerSecond.toFixed(1)}/s
            </span>
            <span className="text-xs text-slate-500">
              ({holdMetrics.attemptsTotal} total)
            </span>
          </div>
          <div className="mt-2 text-xs text-slate-400">
            Successful Holds:{' '}
            <span className="font-mono font-semibold text-emerald-300">
              {holdMetrics.successfulHolds}
            </span>
          </div>
        </div>

        <div className="rounded-2xl border border-slate-800 bg-slate-900/70 p-4">
          <div className="text-xs font-medium text-slate-400">Booking Conflicts</div>
          <div
            data-testid="metric-booking-conflicts"
            className="mt-1 font-mono text-2xl font-bold text-amber-300"
          >
            {holdMetrics.bookingConflicts}
          </div>
          <div className="mt-2 text-xs text-slate-400">
            Hold Expirations:{' '}
            <span className="font-mono font-semibold text-slate-200">
              {holdMetrics.holdExpirations}
            </span>
          </div>
        </div>

        <div className="rounded-2xl border border-slate-800 bg-slate-900/70 p-4">
          <div className="text-xs font-medium text-slate-400">Request Latency (p95)</div>
          <div data-testid="metric-p95-latency" className="mt-1 font-mono text-2xl font-bold text-sky-300">
            {holdMetrics.p95Ready && holdMetrics.p95LatencyMs !== null
              ? `${holdMetrics.p95LatencyMs.toFixed(1)} ms`
              : `N/A (${holdMetrics.sampleCount}/20)`}
          </div>
          <div className="mt-2 text-xs text-slate-400">
            Avg: {holdMetrics.avgLatencyMs !== null ? `${holdMetrics.avgLatencyMs.toFixed(1)} ms` : '—'} ·
            DB Update SQL:{' '}
            {holdMetrics.dbUpdateAvgMs !== null ? `${holdMetrics.dbUpdateAvgMs.toFixed(1)} ms` : '—'}
          </div>
        </div>

        <div className="rounded-2xl border border-slate-800 bg-slate-900/70 p-4">
          <div className="flex items-center justify-between">
            <span className="text-xs font-medium text-slate-400">Payment Worker</span>
            <span
              data-testid="worker-status-badge"
              className={`rounded-full px-2 py-0.5 text-[10px] font-bold uppercase ${
                checkoutPipeline.workerStatus === 'ACTIVE'
                  ? 'bg-emerald-500/20 text-emerald-300'
                  : checkoutPipeline.workerStatus === 'PAUSED'
                  ? 'bg-amber-500/20 text-amber-300'
                  : 'bg-rose-500/20 text-rose-300'
              }`}
            >
              {checkoutPipeline.workerStatus}
            </span>
          </div>
          <div className="mt-1 font-mono text-2xl font-bold text-white">
            {checkoutPipeline.pendingCheckouts}{' '}
            <span className="text-xs font-normal text-slate-400">pending payments</span>
          </div>
          <div className="mt-2 text-xs text-slate-400">
            Unpublished Outbox: API{' '}
            <span className="font-mono text-white">{checkoutPipeline.apiUnpublishedOutbox}</span> · Worker{' '}
            <span className="font-mono text-white">{checkoutPipeline.workerUnpublishedOutbox}</span>
          </div>
        </div>
      </section>

      {/* Seat Heatmap + Latest Load Run */}
      <div className="grid gap-6 lg:grid-cols-2">
        <section className="rounded-2xl border border-slate-800 bg-slate-900/70 p-5">
          <div className="mb-4 flex flex-wrap items-center justify-between gap-2">
            <div>
              <h2 className="text-base font-semibold text-white">Live Seat Heatmap</h2>
              <p className="text-xs text-slate-400">
                Available, held, and booked counts updated via SSE.
              </p>
            </div>
            <select
              aria-label="Heatmap event selector"
              value={heatmapEventId ?? ''}
              onChange={(e) => {
                const nextId = e.target.value;
                setHeatmapEventId(nextId);
                void loadDashboard(nextId);
              }}
              className="rounded-lg border border-slate-700 bg-slate-950 px-2.5 py-1 text-xs text-white"
            >
              {events.map((ev) => (
                <option key={ev.id} value={ev.id}>
                  {ev.name}
                </option>
              ))}
            </select>
          </div>

          {heatmapDetail && (
            <>
              <div className="mb-4 flex flex-wrap gap-2 text-xs">
                <span className="rounded-lg bg-emerald-500/15 px-2.5 py-1 font-medium text-emerald-300">
                  Available: {heatmapDetail.counts.available}
                </span>
                <span className="rounded-lg bg-amber-500/15 px-2.5 py-1 font-medium text-amber-300">
                  Held: {heatmapDetail.counts.held}
                </span>
                <span className="rounded-lg bg-indigo-500/15 px-2.5 py-1 font-medium text-indigo-300">
                  Booked: {heatmapDetail.counts.booked}
                </span>
              </div>

              <div
                className={
                  heatmapDetail.seats.length === 1
                    ? 'flex justify-center py-4'
                    : 'grid grid-cols-8 gap-1.5'
                }
              >
                {heatmapDetail.seats.map((seat) => (
                  <div
                    key={seat.id}
                    title={`${seat.seatCode}: ${seat.status}`}
                    className={`flex flex-col items-center justify-center rounded-lg border px-2 py-2 font-mono text-[11px] font-bold ${
                      heatmapDetail.seats.length === 1 ? 'min-w-[120px] py-4 text-sm' : ''
                    } ${
                      seat.status === 'AVAILABLE'
                        ? 'border-emerald-500/40 bg-emerald-500/15 text-emerald-200'
                        : seat.status === 'HELD'
                        ? 'border-amber-500/40 bg-amber-500/20 text-amber-200'
                        : 'border-indigo-500/40 bg-indigo-500/25 text-indigo-200'
                    }`}
                  >
                    <span>{seat.seatCode}</span>
                    <span className="text-[9px] font-normal uppercase opacity-80">
                      {seat.status === 'AVAILABLE' ? 'Avail' : seat.status}
                    </span>
                  </div>
                ))}
              </div>
            </>
          )}
        </section>

        <section className="rounded-2xl border border-slate-800 bg-slate-900/70 p-5">
          <div className="mb-4 flex items-center justify-between">
            <div className="flex items-center gap-2">
              <Server className="h-5 w-5 text-violet-400" />
              <h2 className="text-base font-semibold text-white">Latest Load-Run Result</h2>
            </div>
            {latestLoadRun && (
              <span className="inline-flex items-center gap-1 rounded-full bg-emerald-500/15 px-2.5 py-0.5 text-xs font-semibold text-emerald-300">
                <ShieldCheck className="h-3.5 w-3.5" />
                DB Bookings: {latestLoadRun.dbBookingCount}
              </span>
            )}
          </div>

          {latestLoadRun ? (
            <div data-testid="load-run-summary" className="space-y-4">
              <div className="grid grid-cols-3 gap-2.5 sm:grid-cols-5">
                <div className="rounded-xl bg-slate-950/70 p-2.5 text-center">
                  <div className="text-[11px] text-slate-400">Attempted</div>
                  <div className="font-mono text-lg font-bold text-white">
                    {latestLoadRun.attemptedRequests}
                  </div>
                </div>
                <div className="rounded-xl bg-slate-950/70 p-2.5 text-center">
                  <div className="text-[11px] text-slate-400">Holds</div>
                  <div className="font-mono text-lg font-bold text-emerald-300">
                    {latestLoadRun.successfulHolds}
                  </div>
                </div>
                <div className="rounded-xl bg-slate-950/70 p-2.5 text-center">
                  <div className="text-[11px] text-slate-400">Conflicts</div>
                  <div className="font-mono text-lg font-bold text-amber-300">
                    {latestLoadRun.conflicts}
                  </div>
                </div>
                <div className="rounded-xl bg-slate-950/70 p-2.5 text-center">
                  <div className="text-[11px] text-slate-400">Errors</div>
                  <div className="font-mono text-lg font-bold text-rose-300">
                    {latestLoadRun.errors}
                  </div>
                </div>
                <div className="rounded-xl bg-slate-950/70 p-2.5 text-center">
                  <div className="text-[11px] text-slate-400">Confirmed</div>
                  <div className="font-mono text-lg font-bold text-indigo-300">
                    {latestLoadRun.confirmedBookings}
                  </div>
                </div>
              </div>

              <div className="rounded-xl border border-slate-800 bg-slate-950/60 p-3 text-xs text-slate-300 space-y-1.5">
                <div className="flex flex-wrap items-center justify-between gap-2">
                  <span>
                    Winner Checkout:{' '}
                    <strong className="font-mono text-white">
                      {latestLoadRun.winnerCheckoutStatus ?? 'N/A'}
                    </strong>
                  </span>
                  <span>
                    Duration:{' '}
                    <strong className="font-mono text-white">{latestLoadRun.durationMs} ms</strong>
                    {latestLoadRun.p95LatencyMs !== null &&
                      ` · Race p95: ${latestLoadRun.p95LatencyMs.toFixed(1)} ms`}
                  </span>
                </div>
                {latestLoadRun.ticketReference && (
                  <div>
                    Ticket Issued:{' '}
                    <strong className="font-mono text-emerald-300">
                      {latestLoadRun.ticketReference}
                    </strong>
                  </div>
                )}
                <div className="flex flex-wrap items-center gap-2 pt-1">
                  <span className="text-slate-400">Replica Distribution:</span>
                  {Object.entries(latestLoadRun.replicaCounts).map(([replica, count]) => (
                    <span
                      key={replica}
                      className="rounded border border-slate-700 bg-slate-900 px-2 py-0.5 font-mono text-[11px] text-sky-300"
                    >
                      {replica}: {count}
                    </span>
                  ))}
                </div>
              </div>
            </div>
          ) : (
            <div className="rounded-xl border border-dashed border-slate-800 p-8 text-center text-xs text-slate-500">
              No load run executed yet. Trigger a 100-buyer or 500-buyer race in Demo Controls above.
            </div>
          )}
        </section>
      </div>

      {/* Pipeline Summary + Replay / Idempotency Counters */}
      <section className="grid gap-4 sm:grid-cols-2 lg:grid-cols-4">
        <div className="flex items-center gap-3 rounded-xl border border-slate-800 bg-slate-900/60 p-3.5">
          <CheckCircle2 className="h-5 w-5 text-emerald-400" />
          <div>
            <div className="text-xs text-slate-400">Confirmed Bookings</div>
            <div className="font-mono text-lg font-bold text-white">
              {checkoutPipeline.confirmedBookings}
            </div>
          </div>
        </div>
        <div className="flex items-center gap-3 rounded-xl border border-slate-800 bg-slate-900/60 p-3.5">
          <AlertTriangle className="h-5 w-5 text-rose-400" />
          <div>
            <div className="text-xs text-slate-400">Failed / Reversed</div>
            <div className="font-mono text-lg font-bold text-white">
              {checkoutPipeline.failedPayments} / {checkoutPipeline.reversedPayments}
            </div>
          </div>
        </div>
        <div className="flex items-center gap-3 rounded-xl border border-slate-800 bg-slate-900/60 p-3.5">
          <Cpu className="h-5 w-5 text-sky-400" />
          <div>
            <div className="text-xs text-slate-400">Worker Processed / Deduped</div>
            <div className="font-mono text-lg font-bold text-white">
              {checkoutPipeline.workerProcessedPayments} / {checkoutPipeline.workerDeduplicatedRequests}
            </div>
          </div>
        </div>
        <div className="flex items-center gap-3 rounded-xl border border-slate-800 bg-slate-900/60 p-3.5">
          <Database className="h-5 w-5 text-violet-400" />
          <div>
            <div className="text-xs text-slate-400">Replayed Results</div>
            <div className="font-mono text-lg font-bold text-white">
              {checkoutPipeline.workerReplayedResults}
            </div>
          </div>
        </div>
      </section>

      {/* Activity Feeds & Failed Events Inspector */}
      <div className="grid gap-6 lg:grid-cols-3">
        <section className="rounded-2xl border border-slate-800 bg-slate-900/70 p-5">
          <h2 className="mb-3 flex items-center gap-2 text-sm font-semibold text-white">
            <CheckCircle2 className="h-4 w-4 text-emerald-400" />
            Bookings, Payments & Expirations
          </h2>
          <div className="max-h-72 space-y-2 overflow-y-auto pr-1">
            {overview.recentKeyOutcomes.length === 0 ? (
              <p className="text-xs text-slate-500">No outcomes recorded yet.</p>
            ) : (
              overview.recentKeyOutcomes.map((item) => (
                <div
                  key={item.id}
                  className="rounded-lg border border-slate-800 bg-slate-950/70 px-3 py-2 text-xs"
                >
                  <div className="flex items-center justify-between gap-2">
                    <span className="font-mono font-semibold text-indigo-300">
                      {item.activityType}
                    </span>
                    <span className="font-mono text-[10px] text-slate-500">
                      {item.replicaId}
                    </span>
                  </div>
                  <p className="mt-0.5 text-slate-300">{item.message}</p>
                </div>
              ))
            )}
          </div>
        </section>

        <section className="rounded-2xl border border-slate-800 bg-slate-900/70 p-5">
          <h2 className="mb-3 flex items-center gap-2 text-sm font-semibold text-white">
            <Clock className="h-4 w-4 text-amber-400" />
            Live Stream Activity
          </h2>
          <div className="max-h-72 space-y-2 overflow-y-auto pr-1">
            {overview.recentActivity.length === 0 ? (
              <p className="text-xs text-slate-500">No activity recorded yet.</p>
            ) : (
              overview.recentActivity.map((item) => (
                <div
                  key={item.id}
                  className="rounded-lg border border-slate-800 bg-slate-950/70 px-3 py-2 text-xs"
                >
                  <div className="flex items-center justify-between gap-2">
                    <span className="font-mono text-[11px] font-semibold text-slate-200">
                      {item.activityType}
                    </span>
                    <span className="font-mono text-[10px] text-slate-500">
                      {item.replicaId}
                    </span>
                  </div>
                  <p className="mt-0.5 text-slate-400">{item.message}</p>
                </div>
              ))
            )}
          </div>
        </section>

        <section className="rounded-2xl border border-slate-800 bg-slate-900/70 p-5">
          <h2 className="mb-3 flex items-center gap-2 text-sm font-semibold text-white">
            <AlertOctagon className="h-4 w-4 text-rose-400" />
            Failed / Dead-Letter Events
          </h2>
          <div className="max-h-72 space-y-2 overflow-y-auto pr-1">
            {overview.failedEvents.length === 0 ? (
              <p className="text-xs text-slate-500">
                No dead-lettered events. Consumer retries and outbox delivery are healthy.
              </p>
            ) : (
              overview.failedEvents.map((fe) => (
                <div
                  key={fe.id}
                  className="rounded-lg border border-rose-500/30 bg-rose-500/10 px-3 py-2 text-xs"
                >
                  <div className="flex items-center justify-between font-mono text-[11px]">
                    <span className="font-bold text-rose-300">
                      {fe.source} · {fe.eventType}
                    </span>
                    <span className="text-slate-400">{fe.attempts} attempts</span>
                  </div>
                  <div className="mt-0.5 font-mono text-[10px] text-slate-400">{fe.topic}</div>
                  <p className="mt-1 text-rose-200">{fe.errorMessage}</p>
                </div>
              ))
            )}
          </div>
        </section>
      </div>
    </div>
  );
}
