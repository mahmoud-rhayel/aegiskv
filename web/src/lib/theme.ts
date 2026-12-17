import type { EventLevel, PacketKind, Role } from "../model";

export const ROLE_COLOR: Record<Role, string> = {
  leader: "#d28e05",
  follower: "#338ced",
  candidate: "#e24d8b",
  "pre-candidate": "#e24d8b",
  down: "#5d6a86",
};

// Packet kinds reuse the validated role hues (append comes from the leader,
// votes from candidates); shape is the second encoding.
export const PACKET_COLOR: Record<PacketKind, string> = {
  heartbeat: "#c9d3e6",
  append: "#d28e05",
  vote: "#e24d8b",
  snapshot: "#338ced",
};

export const SERIES = {
  writes: "#338ced",
  reads: "#e76624",
  p99: "#00a888",
} as const;

export const LEVEL_COLOR: Record<EventLevel, string> = {
  info: "#7584a3",
  good: "#0aac23",
  warn: "#fbb315",
  bad: "#dc3c3d",
};

export const CRITICAL = "#dc3c3d";
export const WARNING = "#fbb315";
