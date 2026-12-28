// Benchmark guest: drops deletes (as the filter script).
export const process = {
  processBatch(batch) {
    return JSON.stringify(JSON.parse(batch).filter((e) => e.op !== "d"));
  },
};
