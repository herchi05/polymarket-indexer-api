// src_new/log.ts

export function log(level: "info" | "warn" | "error", msg: string, extra?: Record<string, unknown>): void {
  const record: Record<string, unknown> = { ts: new Date().toISOString(), level, msg };
  if (extra) Object.assign(record, extra);
  const line = JSON.stringify(record) + "\n";
  if (level === "error" || level === "warn") process.stderr.write(line);
  else process.stdout.write(line);
}
