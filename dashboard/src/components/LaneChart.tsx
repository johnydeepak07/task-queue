import {
  LineChart, Line, XAxis, YAxis, CartesianGrid,
  Tooltip, Legend, ResponsiveContainer,
} from 'recharts';
import type { Point } from '../types';
import { LANE_COLORS, PENDING_COLOR } from '../types';

export default function LaneChart({ history }: { history: Point[] }) {
  return (
    <div style={{ background: '#161922', borderRadius: 8, padding: 16 }}>
      <ResponsiveContainer width="100%" height={340}>
        <LineChart data={history}>
          <CartesianGrid stroke="#242938" />
          <XAxis dataKey="time" stroke="#8b93a1" minTickGap={40} />
          <YAxis stroke="#8b93a1" allowDecimals={false} />
          <Tooltip contentStyle={{ background: '#161922', border: '1px solid #242938' }} />
          <Legend />
          <Line type="monotone" dataKey="cpu" stroke={LANE_COLORS.cpu} dot={false} strokeWidth={2} isAnimationActive={false} />
          <Line type="monotone" dataKey="io" stroke={LANE_COLORS.io} dot={false} strokeWidth={2} isAnimationActive={false} />
          <Line type="monotone" dataKey="ml" stroke={LANE_COLORS.ml} dot={false} strokeWidth={2} isAnimationActive={false} />
          <Line type="monotone" dataKey="pending" stroke={PENDING_COLOR} dot={false} strokeDasharray="4 3" isAnimationActive={false} />
        </LineChart>
      </ResponsiveContainer>
    </div>
  );
}
