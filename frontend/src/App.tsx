import { useState } from 'react';
import { Activity, Ticket } from 'lucide-react';
import { BuyerView } from './components/BuyerView';
import { OperationsDashboard } from './components/OperationsDashboard';
import type { StreamConnectionState } from './types';

type Tab = 'tickets' | 'ops';

export function App() {
  const [activeTab, setActiveTab] = useState<Tab>('tickets');
  const [streamState, setStreamState] = useState<StreamConnectionState>('connecting');
  const [replicaId, setReplicaId] = useState<string | null>(null);

  return (
    <div className="min-h-screen bg-slate-950 text-slate-100">
      <header className="sticky top-0 z-20 border-b border-slate-800/80 bg-slate-950/90 backdrop-blur">
        <div className="mx-auto flex max-w-7xl flex-wrap items-center justify-between gap-4 px-4 py-3 sm:px-6">
          <div className="flex items-center gap-3">
            <div className="flex h-9 w-9 items-center justify-center rounded-xl bg-indigo-500 font-mono text-sm font-bold text-white shadow-lg shadow-indigo-500/25">
              DE
            </div>
            <div>
              <div className="flex items-center gap-2">
                <span className="text-base font-bold tracking-tight text-white">DropEngine</span>
                <span className="rounded bg-indigo-500/15 px-1.5 py-0.5 text-[10px] font-semibold uppercase tracking-wider text-indigo-300">
                  Ticket Drops
                </span>
              </div>
              <p className="text-xs text-slate-400">
                Distributed Reservation & Outbox Recovery Engine
              </p>
            </div>
          </div>

          <nav className="flex items-center gap-1 rounded-xl border border-slate-800 bg-slate-900 p-1">
            <button
              type="button"
              onClick={() => setActiveTab('tickets')}
              className={`inline-flex items-center gap-2 rounded-lg px-3.5 py-1.5 text-xs font-semibold transition ${
                activeTab === 'tickets'
                  ? 'bg-indigo-500 text-white shadow'
                  : 'text-slate-300 hover:text-white'
              }`}
            >
              <Ticket className="h-3.5 w-3.5" />
              Buy Tickets
            </button>
            <button
              type="button"
              onClick={() => setActiveTab('ops')}
              className={`inline-flex items-center gap-2 rounded-lg px-3.5 py-1.5 text-xs font-semibold transition ${
                activeTab === 'ops'
                  ? 'bg-indigo-500 text-white shadow'
                  : 'text-slate-300 hover:text-white'
              }`}
            >
              <Activity className="h-3.5 w-3.5" />
              Operations Dashboard
            </button>
          </nav>

          <div className="hidden items-center gap-2 text-xs text-slate-400 sm:flex">
            <span
              className={`h-2 w-2 rounded-full ${
                streamState === 'connected' ? 'bg-emerald-400' : 'bg-amber-400 animate-pulse'
              }`}
            />
            <span>{streamState === 'connected' ? 'Live Stream' : 'Reconnecting'}</span>
            {replicaId && <span className="font-mono text-slate-500">· {replicaId}</span>}
          </div>
        </div>
      </header>

      <main className="mx-auto max-w-7xl px-4 py-6 sm:px-6">
        {activeTab === 'tickets' ? (
          <BuyerView
            onStatusChange={(state, replica) => {
              setStreamState(state);
              if (replica) setReplicaId(replica);
            }}
          />
        ) : (
          <OperationsDashboard />
        )}
      </main>
    </div>
  );
}

export default App;
