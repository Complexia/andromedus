// One runner, one stream per client. Don't let a hung upgrade consume the
// entire setup window, or a stale ACK survive a reconnect during calibration.
export class JoinError extends Error {
  constructor(report) {
    super(
      "Join failed " +
        report.ready +
        "/" +
        report.total +
        " " +
        JSON.stringify(report),
    );
    this.report = report;
  }
}

export function trackJoins(total, clock, start = Infinity) {
  const interruptions = [];
  const peers = [];
  const closes = {};
  let ready = 0,
    terminal,
    timeouts = 0,
    ackTimeouts = 0,
    maxOpenMs = 0,
    maxAckMs = 0;
  function report() {
    const connecting = peers.filter((p) => p.open == null).length;
    return {
      total,
      ready,
      queued: total - peers.length,
      connecting,
      awaitingAck: peers.length - connecting - ready,
      maxOpenMs: Math.round(maxOpenMs),
      maxAckMs: Math.round(maxAckMs),
      timeouts,
      ackTimeouts,
      closes: { ...closes },
      terminal,
    };
  }
  return {
    // Limit outstanding handshakes, including subscription acknowledgements.
    // Already connected clients stay in the room as the next ones start.
    get full() {
      return peers.length - ready >= 6;
    },
    check(deadline) {
      if (terminal || (ready < total && clock() >= deadline))
        throw new JoinError(report());
      return ready === total;
    },
    report,
    interruptions() { return interruptions.map((item) => ({ ...item })); },
    peer() {
      const p = { since: clock(), open: null, ready: false };
      peers.push(p);
      return {
        status(status) {
          if (status !== "connected") return;
          p.open = clock();
          maxOpenMs = Math.max(maxOpenMs, p.open - p.since);
        },
        error(code) {
          if (code === "timeout") {
            timeouts++;
            if (p.open != null) ackTimeouts++;
          }
          if (
            ["unauthorized", "forbidden", "invalid", "limit_exceeded"].includes(
              code,
            )
          )
            terminal = code;
        },
        options: {
          handshakeTimeoutMs: 5000,
          onClose({ code }) {
            closes[code] = (closes[code] || 0) + 1;
            p.since = clock();
            if (p.ready && p.since >= start && interruptions.length < 64) {
              p.loss = { code, atMs: Math.round(p.since - start) };
              interruptions.push(p.loss);
            }
            p.open = null;
            if (p.ready) ready--;
            p.ready = false;
            if (terminal) return "stop";
          },
          // SDK fires after hello and all initial subscription acknowledgements.
          onReady() {
            if (p.open == null || p.ready) return;
            maxAckMs = Math.max(maxAckMs, clock() - p.open);
            if (p.loss) {
              p.loss.readyMs = Math.round(clock() - start);
              p.loss = undefined;
            }
            p.ready = true;
            ready++;
          },
        },
      };
    },
  };
}
