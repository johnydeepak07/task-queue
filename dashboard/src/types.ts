export type Lane = 'cpu' | 'io' | 'ml';

export interface Stats {
  depths: Record<Lane, number>;
  pending: Record<Lane, number>;
  total_queued: number;
  dead_letter: number;
  timestamp: number;
}

export interface Point {
  time: string;
  cpu: number;
  io: number;
  ml: number;
  pending: number;
}

export const LANE_COLORS: Record<Lane, string> = {
  cpu: '#f43f5e',
  io: '#f59e0b',
  ml: '#22c55e',
};

export const PENDING_COLOR = '#60a5fa';
