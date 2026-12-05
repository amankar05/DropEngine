import { Armchair, CheckCircle2, Clock } from 'lucide-react';
import type { SeatDto } from '../types';

interface SeatMapProps {
  seats: SeatDto[];
  currentBuyerId: string | null;
  selectedSeatId: string | null;
  busySeatId: string | null;
  onSelectSeat: (seat: SeatDto) => void;
}

function formatPrice(cents: number): string {
  return `$${(cents / 100).toFixed(0)}`;
}

export function SeatMap({
  seats,
  currentBuyerId,
  selectedSeatId,
  busySeatId,
  onSelectSeat,
}: SeatMapProps) {
  const rowsMap = new Map<string, SeatDto[]>();
  for (const seat of seats) {
    const existing = rowsMap.get(seat.rowLabel) ?? [];
    existing.push(seat);
    rowsMap.set(seat.rowLabel, existing);
  }
  const rows = Array.from(rowsMap.entries());

  return (
    <div className="rounded-2xl border border-slate-800 bg-slate-900/70 p-6 shadow-xl">
      <div className="mb-6 flex flex-wrap items-center justify-between gap-4">
        <div>
          <h2 className="text-lg font-semibold text-white">Interactive Seat Map</h2>
          <p className="text-sm text-slate-400">
            Click an available seat to place a 2-minute hold, or click a held seat to test conflict handling.
          </p>
        </div>

        <div className="flex flex-wrap items-center gap-3 text-xs font-medium" aria-label="Seat status legend">
          <span className="inline-flex items-center gap-1.5 rounded-full border border-emerald-500/40 bg-emerald-500/10 px-3 py-1 text-emerald-300">
            <Armchair className="h-3.5 w-3.5" aria-hidden="true" />
            Available
          </span>
          <span className="inline-flex items-center gap-1.5 rounded-full border border-amber-500/40 bg-amber-500/10 px-3 py-1 text-amber-300">
            <Clock className="h-3.5 w-3.5" aria-hidden="true" />
            Held
          </span>
          <span className="inline-flex items-center gap-1.5 rounded-full border border-indigo-500/40 bg-indigo-500/10 px-3 py-1 text-indigo-300">
            <CheckCircle2 className="h-3.5 w-3.5" aria-hidden="true" />
            Booked
          </span>
        </div>
      </div>

      <div className="mb-6 rounded-xl border border-slate-700/70 bg-gradient-to-r from-indigo-950/60 via-slate-800/70 to-indigo-950/60 py-2.5 text-center text-xs font-semibold uppercase tracking-[0.25em] text-slate-300">
        Stage / Drop Front
      </div>

      <div className="space-y-3">
        {rows.map(([rowLabel, rowSeats]) => {
          const isSingleSeat = seats.length === 1;
          return (
            <div key={rowLabel} className="flex items-center gap-3">
              <div className="w-16 shrink-0 text-right">
                <span className="text-xs font-semibold text-slate-300">Row {rowLabel}</span>
                <div className="text-[11px] text-slate-500">{rowSeats[0]?.section}</div>
              </div>

              <div
                className={
                  isSingleSeat
                    ? 'flex flex-1 justify-center'
                    : 'grid flex-1 grid-cols-4 gap-2.5 sm:grid-cols-8'
                }
              >
                {rowSeats.map((seat) => {
                  const heldByMe =
                    seat.status === 'HELD' &&
                    currentBuyerId !== null &&
                    seat.heldByBuyerId === currentBuyerId;
                  const isBusy = busySeatId === seat.id;
                  const isSelected = selectedSeatId === seat.id;

                  let cardStyle =
                    'border-emerald-500/40 bg-emerald-500/10 text-emerald-100 hover:border-emerald-400 hover:bg-emerald-500/20';
                  let stateLabel = 'Avail';
                  let Icon = Armchair;

                  if (seat.status === 'HELD') {
                    cardStyle = heldByMe
                      ? 'border-amber-400 bg-amber-500/25 text-amber-100 ring-2 ring-amber-400/50'
                      : 'border-amber-500/40 bg-amber-500/10 text-amber-200 hover:border-amber-400';
                    stateLabel = heldByMe ? 'Yours' : 'Held';
                    Icon = Clock;
                  } else if (seat.status === 'BOOKED') {
                    cardStyle =
                      'border-indigo-500/40 bg-indigo-500/15 text-indigo-200 opacity-85 hover:border-indigo-400/60';
                    stateLabel = 'Booked';
                    Icon = CheckCircle2;
                  }

                  return (
                    <button
                      key={seat.id}
                      type="button"
                      disabled={isBusy}
                      onClick={() => onSelectSeat(seat)}
                      aria-label={`Seat ${seat.seatCode} - ${
                        seat.status === 'AVAILABLE'
                          ? 'Available'
                          : heldByMe
                          ? 'Held by you'
                          : seat.status === 'HELD'
                          ? 'Held'
                          : 'Booked'
                      } - ${formatPrice(seat.priceCents)}`}
                      className={`group relative flex flex-col items-center justify-center rounded-xl border px-2 py-2.5 text-center transition ${
                        isSingleSeat ? 'min-w-[160px] py-5' : ''
                      } ${cardStyle} ${isSelected ? 'ring-2 ring-sky-400' : ''} ${
                        isBusy ? 'animate-pulse cursor-wait' : 'cursor-pointer'
                      }`}
                    >
                      <Icon className="mb-1 h-4 w-4 shrink-0" aria-hidden="true" />
                      <span className="font-mono text-sm font-bold leading-none">
                        {seat.seatCode}
                      </span>
                      <span className="mt-1 text-[10px] font-semibold uppercase tracking-wide opacity-90">
                        {stateLabel} · {formatPrice(seat.priceCents)}
                      </span>
                    </button>
                  );
                })}
              </div>
            </div>
          );
        })}
      </div>
    </div>
  );
}
