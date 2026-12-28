// A `wasm` processor that replaces `after.email` with "***".
import { log } from "deltaforge:processor/host@0.1.0";

export const process = {
  processBatch(batch) {
    const events = JSON.parse(batch);
    let masked = 0;
    for (const e of events) {
      if (e.after && "email" in e.after) {
        e.after.email = "***";
        masked++;
      }
    }
    log("debug", `masked ${masked} events`);
    return JSON.stringify(events);
  },
};
