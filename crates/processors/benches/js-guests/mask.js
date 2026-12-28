// Benchmark guest: sets `after.email` to "***" (as the mask script).
export const process = {
  processBatch(batch) {
    const events = JSON.parse(batch);
    for (const e of events) {
      if (e.after) e.after.email = "***";
    }
    return JSON.stringify(events);
  },
};
