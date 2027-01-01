// Observe every connection attempt, even sockets replaced during setup.
// Workers must stay alive until the close handshake or a shared deadline.
export function trackSockets() {
  let sockets = 0,
    pending = 0,
    unclean = 0,
    done;
  const codes = {};
  return {
    watch(socket) {
      sockets++;
      pending++;
      socket.addEventListener(
        "close",
        ({ code, wasClean }) => {
          codes[code] = (codes[code] ?? 0) + 1;
          if (!wasClean) unclean++;
          if (--pending === 0) done?.();
        },
        { once: true },
      );
    },
    async drain(dispose, timeoutMs = 2000) {
      const start = performance.now();
      dispose();
      if (pending) {
        await new Promise((resolve) => {
          const timer = setTimeout(resolve, timeoutMs);
          done = () => {
            clearTimeout(timer);
            resolve();
          };
        });
        done = undefined;
      }
      return {
        sockets,
        codes: { ...codes },
        unclean,
        timedOut: pending,
        waitMs: Math.round(performance.now() - start),
      };
    },
  };
}

// Replay StreamRelay's per-socket bucket at WebSocket.send. This describes
// sender pacing only. The real relay checks after transport and dispatch.
export function trackBursts() {
  const writes = {},
    limitReplies = {};
  let overBudget = 0,
    maxGapMs = 0,
    maxBufferedBytes = 0;
  function count(bins, at) {
    const second = Math.floor(at / 1000);
    bins[second] = (bins[second] ?? 0) + 1;
  }
  return {
    sender() {
      let at,
        lastWrite,
        tokens = 8;
      return (time, buffered, play) => {
        if (at === undefined) at = time;
        if (time > at) {
          tokens = Math.min(16, tokens + (time - at) * 0.03);
          at = time;
        }
        if (tokens >= 1) tokens--;
        else if (play) overBudget++;
        if (!play) return;
        if (lastWrite !== undefined)
          maxGapMs = Math.max(maxGapMs, time - lastWrite);
        lastWrite = time;
        maxBufferedBytes = Math.max(maxBufferedBytes, buffered);
        count(writes, time);
      };
    },
    limit(at) {
      count(limitReplies, at);
    },
    report() {
      return {
        overBudget,
        maxGapMs: Math.round(maxGapMs),
        maxBufferedBytes,
        writes: { ...writes },
        limitReplies: { ...limitReplies },
      };
    },
  };
}

// Delay *all* frames in wire order, including a ping behind a held position.
// Release on a timer even if a paced sender has stopped writing.
export function transportHold(until, clock, write) {
  const queue = [];
  let timer;
  function clear() {
    clearTimeout(timer);
    timer = undefined;
    queue.length = 0;
  }
  function flush() {
    for (const frame of queue) write(frame);
    clear();
  }
  return {
    clear,
    send(frame, holding) {
      if (holding) {
        queue.push(typeof frame === "string" ? frame : frame.slice());
        timer ??= setTimeout(flush, Math.ceil(until - clock()));
      } else {
        if (queue.length) flush();
        write(frame);
      }
    },
  };
}
