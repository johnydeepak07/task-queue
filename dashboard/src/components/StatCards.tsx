import type { Stats } from '../types';
import { LANE_COLORS, PENDING_COLOR } from '../types';

function sum(values: Record<string, number>): number {
  return Object.values(values).reduce((a, b) => a + b, 0);
}

export default function StatCards({ stats }: { stats: Stats | null }) {
  return (
    <div style={{ display: 'flex', gap: 12, marginBottom: 24, flexWrap: 'wrap' }}>
      <Stat label="CPU lane" value={stats?.depths.cpu ?? 0} color={LANE_COLORS.cpu} />
      <Stat label="IO lane" value={stats?.depths.io ?? 0} color={LANE_COLORS.io} />
      <Stat label="ML lane" value={stats?.depths.ml ?? 0} color={LANE_COLORS.ml} />
      <Stat label="In flight" value={stats ? sum(stats.pending) : 0} color={PENDING_COLOR} />
      <Stat label="Dead letter" value={stats?.dead_letter ?? 0} color="#a855f7" />
    </div>
  );
}

function Stat({ label, value, color }: { label: string; value: number; color: string }) {
  return (
    <div style={{ background: '#161922', border: `1px solid ${color}33`, borderRadius: 8, padding: '12px 20px', minWidth: 120 }}>
      <div style={{ color: '#8b93a1', fontSize: 12 }}>{label}</div>
      <div style={{ color, fontSize: 28, fontWeight: 600 }}>{value}</div>
    </div>
  );
}
