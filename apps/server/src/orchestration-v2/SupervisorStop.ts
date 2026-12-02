import { statSync } from "node:fs";
import { isAbsolute } from "node:path";

export function supervisorStopBlocksStart(
  threadId: string,
  env: Readonly<Record<string, string | undefined>>,
): boolean {
  if (threadId !== env.T3CODE_SUPERVISOR_STOP_THREAD_ID) return false;
  const path = env.T3CODE_SUPERVISOR_STOP_PATH;
  if (!path || !isAbsolute(path)) return true;
  try {
    statSync(path);
    return true;
  } catch (error) {
    // A missing marker allows the scoped holder to start. I/O failures hold it.
    return (error as NodeJS.ErrnoException).code !== "ENOENT";
  }
}
