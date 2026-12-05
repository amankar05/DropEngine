import { useEffect, useState } from 'react';
import {
  AlertTriangle,
  CheckCircle2,
  Clock,
  CreditCard,
  Loader2,
  RefreshCw,
  Ticket,
  XCircle,
} from 'lucide-react';
import type {
  BuyerSessionInfo,
  CheckoutAttemptResponse,
  HoldResponse,
  PaymentMode,
} from '../types';

interface CheckoutSidebarProps {
  session: BuyerSessionInfo | null;
  activeHold: HoldResponse | null;
  checkoutAttempt: CheckoutAttemptResponse | null;
  clockOffsetMs: number;
  isSubmittingCheckout: boolean;
  isReleasingHold: boolean;
  onStartCheckout: (mode: PaymentMode) => void;
  onReleaseHold: () => void;
  onCountdownExpired: () => void;
}

function formatMoney(cents: number): string {
  return `$${(cents / 100).toFixed(2)}`;
}

function formatCountdown(remainingMs: number): string {
  const totalSeconds = Math.max(0, Math.ceil(remainingMs / 1000));
  const mins = Math.floor(totalSeconds / 60);
  const secs = totalSeconds % 60;
  return `${String(mins).padStart(2, '0')}:${String(secs).padStart(2, '0')}`;
}

export function CheckoutSidebar({
  session,
  activeHold,
  checkoutAttempt,
  clockOffsetMs,
  isSubmittingCheckout,
  isReleasingHold,
  onStartCheckout,
  onReleaseHold,
  onCountdownExpired,
}: CheckoutSidebarProps) {
  const [paymentMode, setPaymentMode] = useState<PaymentMode>('SUCCEED');
  const [remainingMs, setRemainingMs] = useState<number>(0);

  const deadlineIso = activeHold?.expiresAt ?? checkoutAttempt?.holdExpiresAt ?? null;
  const isHoldActive = activeHold !== null && activeHold.status === 'ACTIVE' && remainingMs > 0;

  useEffect(() => {
    if (!deadlineIso) {
      setRemainingMs(0);
      return;
    }

    const deadlineMs = new Date(deadlineIso).getTime();
    let expiredFired = false;

    const tick = () => {
      const serverAlignedNow = Date.now() + clockOffsetMs;
      const diff = Math.max(0, deadlineMs - serverAlignedNow);
      setRemainingMs(diff);
      if (diff <= 0 && !expiredFired) {
        expiredFired = true;
        onCountdownExpired();
      }
    };

    tick();
    const timer = window.setInterval(tick, 250);
    return () => window.clearInterval(timer);
  }, [deadlineIso, clockOffsetMs, onCountdownExpired]);

  const effectiveAttemptStatus =
    checkoutAttempt &&
    checkoutAttempt.status === 'PENDING' &&
    deadlineIso &&
    remainingMs <= 0
      ? 'EXPIRED'
      : checkoutAttempt?.status ?? null;

  return (
    <aside className="rounded-2xl border border-slate-800 bg-slate-900/80 p-5 shadow-xl">
      <div className="mb-4 border-b border-slate-800 pb-4">
        <div className="flex items-center justify-between">
          <h2 className="text-base font-semibold text-white">Reservation & Checkout</h2>
          {session && (
            <span className="rounded-md bg-slate-800 px-2 py-0.5 font-mono text-xs text-sky-300">
              {session.displayName}
            </span>
          )}
        </div>
        {session && (
          <p className="mt-1 font-mono text-[11px] text-slate-500">
            Session ID: {session.buyerId}
          </p>
        )}
      </div>

      {!activeHold && !checkoutAttempt && (
        <div className="rounded-xl border border-dashed border-slate-700 bg-slate-950/50 p-6 text-center">
          <Ticket className="mx-auto mb-2 h-8 w-8 text-slate-500" />
          <p className="text-sm font-medium text-slate-300">No seat held yet</p>
          <p className="mt-1 text-xs text-slate-500">
            Select any available seat on the map to reserve it for 2 minutes.
          </p>
        </div>
      )}

      {activeHold && activeHold.status === 'ACTIVE' && (
        <div className="mb-4 rounded-xl border border-amber-500/30 bg-amber-500/10 p-4">
          <div className="flex items-start justify-between gap-2">
            <div>
              <span className="text-xs font-semibold uppercase tracking-wider text-amber-300">
                Active Hold
              </span>
              <h3 className="mt-0.5 text-xl font-bold text-white">
                Seat {activeHold.seatCode}
              </h3>
              <p className="text-xs text-slate-300">
                {activeHold.section} · {formatMoney(activeHold.priceCents)}
              </p>
            </div>
            <div
              data-testid="hold-countdown"
              className={`flex items-center gap-1.5 rounded-lg px-2.5 py-1.5 font-mono text-sm font-bold ${
                remainingMs <= 20_000
                  ? 'bg-rose-500/20 text-rose-300'
                  : 'bg-slate-950/70 text-amber-300'
              }`}
            >
              <Clock className="h-4 w-4" />
              {formatCountdown(remainingMs)}
            </div>
          </div>

          {(!checkoutAttempt || effectiveAttemptStatus === 'FAILED') && isHoldActive && (
            <div className="mt-4 space-y-3 border-t border-amber-500/20 pt-3">
              <div>
                <span className="mb-1.5 block text-xs font-medium text-slate-300">
                  Simulated Payment Outcome
                </span>
                <div className="grid grid-cols-2 gap-2">
                  <button
                    type="button"
                    onClick={() => setPaymentMode('SUCCEED')}
                    className={`rounded-lg border px-2.5 py-1.5 text-xs font-semibold transition ${
                      paymentMode === 'SUCCEED'
                        ? 'border-emerald-400 bg-emerald-500/20 text-emerald-200'
                        : 'border-slate-700 bg-slate-900 text-slate-400 hover:text-slate-200'
                    }`}
                  >
                    Approve Payment
                  </button>
                  <button
                    type="button"
                    onClick={() => setPaymentMode('FAIL')}
                    className={`rounded-lg border px-2.5 py-1.5 text-xs font-semibold transition ${
                      paymentMode === 'FAIL'
                        ? 'border-rose-400 bg-rose-500/20 text-rose-200'
                        : 'border-slate-700 bg-slate-900 text-slate-400 hover:text-slate-200'
                    }`}
                  >
                    Simulate Decline
                  </button>
                </div>
              </div>

              <div className="flex gap-2">
                <button
                  type="button"
                  disabled={isSubmittingCheckout}
                  onClick={() => onStartCheckout(paymentMode)}
                  className="flex flex-1 items-center justify-center gap-2 rounded-xl bg-indigo-500 px-4 py-2.5 text-sm font-semibold text-white shadow hover:bg-indigo-400 disabled:opacity-50"
                >
                  {isSubmittingCheckout ? (
                    <Loader2 className="h-4 w-4 animate-spin" />
                  ) : effectiveAttemptStatus === 'FAILED' ? (
                    <RefreshCw className="h-4 w-4" />
                  ) : (
                    <CreditCard className="h-4 w-4" />
                  )}
                  {effectiveAttemptStatus === 'FAILED' ? 'Retry Payment' : 'Start Checkout'}
                </button>
                {!checkoutAttempt && (
                  <button
                    type="button"
                    disabled={isReleasingHold}
                    onClick={onReleaseHold}
                    className="rounded-xl border border-slate-700 bg-slate-800 px-3 py-2.5 text-xs font-semibold text-slate-300 hover:bg-slate-700 disabled:opacity-50"
                  >
                    Release
                  </button>
                )}
              </div>
            </div>
          )}
        </div>
      )}

      {checkoutAttempt && (
        <div
          data-testid="checkout-status-card"
          className={`rounded-xl border p-4 ${
            effectiveAttemptStatus === 'CONFIRMED'
              ? 'border-emerald-500/40 bg-emerald-500/10'
              : effectiveAttemptStatus === 'FAILED'
              ? 'border-rose-500/40 bg-rose-500/10'
              : effectiveAttemptStatus === 'EXPIRED'
              ? 'border-slate-600 bg-slate-800/70'
              : 'border-sky-500/40 bg-sky-500/10'
          }`}
        >
          <div className="flex items-center justify-between">
            <span className="text-xs font-semibold uppercase tracking-wider text-slate-300">
              Checkout Status
            </span>
            <span
              data-testid="checkout-status-badge"
              className={`inline-flex items-center gap-1 rounded-full px-2.5 py-0.5 text-xs font-bold ${
                effectiveAttemptStatus === 'CONFIRMED'
                  ? 'bg-emerald-500/20 text-emerald-300'
                  : effectiveAttemptStatus === 'FAILED'
                  ? 'bg-rose-500/20 text-rose-300'
                  : effectiveAttemptStatus === 'EXPIRED'
                  ? 'bg-slate-700 text-slate-200'
                  : 'bg-sky-500/20 text-sky-300'
              }`}
            >
              {effectiveAttemptStatus === 'PENDING' && (
                <Loader2 className="h-3.5 w-3.5 animate-spin" />
              )}
              {effectiveAttemptStatus === 'CONFIRMED' && (
                <CheckCircle2 className="h-3.5 w-3.5" />
              )}
              {effectiveAttemptStatus === 'FAILED' && <XCircle className="h-3.5 w-3.5" />}
              {effectiveAttemptStatus === 'EXPIRED' && (
                <AlertTriangle className="h-3.5 w-3.5" />
              )}
              {effectiveAttemptStatus}
            </span>
          </div>

          <p className="mt-2 text-xs text-slate-300">
            Seat <span className="font-mono font-bold">{checkoutAttempt.seatCode}</span> ·{' '}
            {formatMoney(checkoutAttempt.amountCents)}
          </p>

          {effectiveAttemptStatus === 'PENDING' && (
            <p className="mt-2 text-xs text-sky-200">
              Outbox published to Kafka. Waiting for payment worker result before hold deadline.
            </p>
          )}

          {effectiveAttemptStatus === 'FAILED' && (
            <p className="mt-2 text-xs text-rose-200">
              {checkoutAttempt.failureReason ?? 'Simulated payment declined.'}{' '}
              {isHoldActive
                ? 'Your hold is still active — you can retry payment above.'
                : 'Your hold has expired.'}
            </p>
          )}

          {effectiveAttemptStatus === 'EXPIRED' && (
            <div className="mt-2 space-y-1 text-xs text-slate-300">
              <p>Hold expired before booking confirmation. No ticket was issued.</p>
              {checkoutAttempt.reversalRecorded && (
                <p className="rounded bg-amber-500/15 px-2 py-1 text-amber-200">
                  Simulated Reversal Recorded ({checkoutAttempt.reversalReference}):{' '}
                  {checkoutAttempt.reversalReason}
                </p>
              )}
            </div>
          )}

          {effectiveAttemptStatus === 'CONFIRMED' && checkoutAttempt.ticketReference && (
            <div className="mt-3 rounded-lg border border-emerald-500/30 bg-slate-950/70 p-3">
              <div className="text-[11px] font-semibold uppercase tracking-wider text-emerald-400">
                Issued Ticket Reference
              </div>
              <div
                data-testid="ticket-reference"
                className="mt-1 font-mono text-lg font-bold tracking-wide text-white"
              >
                {checkoutAttempt.ticketReference}
              </div>
              {checkoutAttempt.paymentReference && (
                <div className="mt-1 font-mono text-[11px] text-slate-400">
                  Payment Ref: {checkoutAttempt.paymentReference}
                </div>
              )}
            </div>
          )}
        </div>
      )}
    </aside>
  );
}
