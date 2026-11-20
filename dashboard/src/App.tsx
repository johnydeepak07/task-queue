import { useEffect, useState } from 'react';
import type { CSSProperties } from 'react';
import axios from 'axios';
import LaneChart from './components/LaneChart';
import StatCards from './components/StatCards';
import type { Lane, Point, Stats } from './types';

const API = import.meta.env.VITE_API_URL || 'http://localhost:8000';
const POLL_MS = 2000;
const MAX_POINTS = 60;   // 2 minutes of history at 2s intervals

const BURSTS: { lane: Lane; handler: string; label: string }[] = [
  { lane: 'cpu', handler: 'sort_numbers', label: 'Burst 40 → CPU' },
  { lane: 'io', handler: 'simulated_io', label: 'Burst 40 → IO' },
  { lane: 'ml', handler: 'simulated_inference', label: 'Burst 40 → ML' },
];

export default function App() {
  const [history, setHistory] = useState<Point[]>([]);
  const [latest, setLatest] = useState<Stats | null>(null);
  const [error, setError] = useState<string | null>(null);

  useEffect(() => {
    const poll = async () => {
      try {
        const { data } = await axios.get<Stats>(`${API}/queue/stats`);
        setLatest(data);
        setError(null);
        setHistory(prev => {
          const point: Point = {
            time: new Date(data.timestamp * 1000).toLocaleTimeString(),
            cpu: data.depths.cpu ?? 0,
            io: data.depths.io ?? 0,
            ml: data.depths.ml ?? 0,
            pending: Object.values(data.pending).reduce((a, b) => a + b, 0),
          };
          // Bounded history — without the slice this array grows without limit
          // and the tab eventually locks up.
          return [...prev, point].slice(-MAX_POINTS);
        });
      } catch {
        setError(`API unreachable at ${API} — is uvicorn running? (A sleeping Render instance takes ~50s to wake.)`);
      }
    };

    poll();
    const timer = setInterval(poll, POLL_MS);
    return () => clearInterval(timer);
  }, []);

  const submitBurst = async (lane: Lane, handler: string) => {
    try {
      await axios.post(`${API}/tasks/bulk?count=40`, {
        handler, lane, payload: lane === 'cpu' ? { n: 20000 } : { seconds: 0.3 },
      });
    } catch {
      setError(`Burst to ${lane} lane failed — API unreachable at ${API}`);
    }
  };

  return (
    <div style={{ background: '#0f1117', color: '#e6e8eb', minHeight: '100vh', padding: 24, fontFamily: 'ui-sans-serif, system-ui' }}>
      <h1 style={{ margin: 0 }}>Task Queue</h1>
      <p style={{ color: '#8b93a1', marginTop: 4 }}>
        Redis Streams · work-stealing workers · polling every {POLL_MS / 1000}s
      </p>

      {error && (
        <div style={{ background: '#3b1218', border: '1px solid #7f1d1d', padding: 12, borderRadius: 6, marginBottom: 16 }}>
          {error}
        </div>
      )}

      <StatCards stats={latest} />

      <div style={{ display: 'flex', gap: 8, marginBottom: 24, flexWrap: 'wrap' }}>
        {BURSTS.map(b => (
          <button key={b.lane} onClick={() => submitBurst(b.lane, b.handler)} style={btn}>
            {b.label}
          </button>
        ))}
      </div>

      <LaneChart history={history} />
    </div>
  );
}

const btn: CSSProperties = {
  background: '#1f2433', color: '#e6e8eb', border: '1px solid #2c3346',
  padding: '8px 14px', borderRadius: 6, cursor: 'pointer',
};
