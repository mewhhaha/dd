// Each invocation owns its timers. Once microtasks have drained, the
// Wasm driver asks for one timer at a time while fetch or waitUntil is pending.
(function (G) {
  const context = G.__dd_context;
  let timers = [];
  G.__dd_clearTimers = function () { timers = []; };
  let next = 1;
  G.setTimeout = function (callback, delay, ...args) {
    if (typeof callback !== "function") throw new TypeError("Expected a timer callback");
    const id = next++;
    const due = Date.now() + Math.max(0, Number(delay) | 0);
    timers.push({ id, due, callback, args, context: context() });
    return id;
  };
  G.clearTimeout = function (id) {
    for (let i = 0; i < timers.length; i++) {
      if (timers[i].id === id) { timers.splice(i, 1); return; }
    }
  };
  G.setInterval = function (callback, delay, ...args) {
    const id = G.setTimeout(callback, delay, ...args);
    timers[timers.length - 1].interval = Math.max(1, Number(delay) | 0);
    return id;
  };
  G.clearInterval = G.clearTimeout;
  G.queueMicrotask = callback => Promise.resolve().then(callback);
  G.__dd_runTimer = function () {
    if (timers.length === 0) return false;
    let first = 0;
    for (let i = 1; i < timers.length; i++) {
      if (timers[i].due < timers[first].due) first = i;
    }
    const timer = timers[first];
    timers.splice(first, 1);
    const delay = timer.due - Date.now();
    if (delay > 0) G.__dd_delay(delay);
    if (timer.interval) {
      timer.due = Date.now() + timer.interval;
      timers.push(timer);
    }
    const callback = timer.callback;
    const previous = context();
    context(timer.context);
    try {
      callback(...timer.args);
    } finally {
      context(previous);
    }
    return true;
  };
})(globalThis);
