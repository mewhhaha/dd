// The host sets the worker clock on entry. Timeline entries retain their JS
// identity and structured-cloned detail across snapshots.
return (() => {
  const { core, dd, primordials: p } = __bootstrap;
  const idl = core.loadExtScript("ext:web/idl.js");
  const { EventTarget } = core.loadExtScript("ext:web/events.js");
  const { DOMException } = core.loadExtScript("ext:web/dom_exception.js");
  const { privateCustomInspect, inspectFields } = core.loadExtScript("ext:web/console.js");
  const cloneDetail = (value) =>
    value === null
      ? null
      : core.loadExtScript("ext:web/structured_clone.js").structuredClone(value);
  const c = idl.converters;
  const token = p.Symbol("performance entry");
  const slot = p.Symbol("performance data");
  const clock = () => dd.frozenPerfNow();
  const timestamp = (value) =>
    typeof value === "number" ? c.DOMHighResTimeStamp(value) : c.DOMString(value);
  const measureOpts = idl.createDictionaryConverter("PerformanceMeasureOptions", [
    { key: "detail", converter: c.any },
    { key: "duration", converter: c.DOMHighResTimeStamp },
    { key: "start", converter: timestamp },
    { key: "end", converter: timestamp },
  ]);
  const markOpts = idl.createDictionaryConverter("PerformanceMarkOptions", [
    { key: "detail", converter: c.any },
    { key: "startTime", converter: c.DOMHighResTimeStamp },
  ]);
  let timeline = [];
  function checked(value) {
    if (value < 0) throw new p.TypeError("A timestamp cannot be negative");
    return value;
  }
  function timeOf(value) {
    if (typeof value === "number") return checked(value);
    for (let i = timeline.length - 1; i >= 0; i--) {
      const entry = timeline[i][slot];
      if (entry.entryType === "mark" && entry.name === value) return entry.startTime;
    }
    throw new DOMException('Cannot find mark: "' + value + '"', "SyntaxError");
  }
  function entries(name, type) {
    const results = p.ArrayPrototypeFilter(
      timeline,
      (e) =>
        (name === undefined || e[slot].name === name) &&
        (type === undefined || e[slot].entryType === type),
    );
    return p.ArrayPrototypeSort(results, (a, b) => a[slot].startTime - b[slot].startTime);
  }
  function clear(type, name) {
    if (name !== undefined) name = c.DOMString(name);
    timeline = p.ArrayPrototypeFilter(
      timeline,
      (e) => e[slot].entryType !== type || (name !== undefined && e[slot].name !== name),
    );
  }
  class PerformanceEntry {
    constructor(key = undefined, data = undefined) {
      if (key !== token) idl.illegalConstructor();
      this[slot] = data;
      this[idl.brand] = idl.brand;
    }
    get name() {
      return this[slot].name;
    }
    get entryType() {
      return this[slot].entryType;
    }
    get startTime() {
      return this[slot].startTime;
    }
    get duration() {
      return this[slot].duration;
    }
    toJSON() {
      return { ...this[slot] };
    }
    [privateCustomInspect](inspect, options) {
      return inspect(
        inspectFields({
          object: this,
          evaluate: p.ObjectPrototypeIsPrototypeOf(PerformanceEntry.prototype, this),
          keys: ["name", "entryType", "startTime", "duration", "detail"],
        }),
        options,
      );
    }
  }
  class PerformanceMark extends PerformanceEntry {
    constructor(name, options = undefined) {
      idl.requiredArguments(arguments.length, 1, "PerformanceMark");
      name = c.DOMString(name);
      const opts = markOpts(options);
      super(token, {
        name,
        entryType: "mark",
        startTime: checked(opts.startTime ?? clock()),
        duration: 0,
        detail: cloneDetail(opts.detail ?? null),
      });
    }
    get detail() {
      return this[slot].detail;
    }
  }
  class PerformanceMeasure extends PerformanceEntry {
    get detail() {
      return this[slot].detail;
    }
  }
  function check(self) {
    idl.assertBranded(self, Performance.prototype);
  }
  class Performance extends EventTarget {
    constructor(key = undefined) {
      if (key !== token) idl.illegalConstructor();
      super();
    }
    get timeOrigin() {
      check(this);
      return 0;
    }
    now() {
      check(this);
      return clock();
    }
    mark(name, options = undefined) {
      check(this);
      idl.requiredArguments(arguments.length, 1, "Performance.mark");
      const entry = new PerformanceMark(name, options);
      p.ArrayPrototypePush(timeline, entry);
      return entry;
    }
    measure(name, options = undefined, endMark = undefined) {
      check(this);
      idl.requiredArguments(arguments.length, 1, "Performance.measure");
      name = c.DOMString(name);
      const o =
        idl.type(options) === "Object" || options == null
          ? measureOpts(options)
          : { start: c.DOMString(options) };
      const end = endMark === undefined ? undefined : c.DOMString(endMark);
      if (end !== undefined && idl.type(options) === "Object" && p.ObjectKeys(o).length)
        throw new p.TypeError("Cannot supply both measure options and an end mark");
      if (o.start !== undefined && o.end !== undefined && o.duration !== undefined)
        throw new p.TypeError("Cannot specify start, end and duration together");
      if (
        idl.type(options) === "Object" &&
        p.ObjectKeys(o).length &&
        o.start === undefined &&
        o.end === undefined
      )
        throw new p.TypeError("Measure options require a start or end");
      let start = o.start === undefined ? 0 : timeOf(o.start);
      let finish = end !== undefined ? timeOf(end) : o.end !== undefined ? timeOf(o.end) : clock();
      if (o.duration !== undefined) {
        const duration = checked(o.duration);
        if (o.start !== undefined) finish = start + duration;
        else start = finish - duration;
      }
      const entry = new PerformanceMeasure(token, {
        name,
        entryType: "measure",
        startTime: start,
        duration: finish - start,
        detail: cloneDetail(o.detail ?? null),
      });
      p.ArrayPrototypePush(timeline, entry);
      return entry;
    }
    clearMarks(name = undefined) {
      check(this);
      clear("mark", name);
    }
    clearMeasures(name = undefined) {
      check(this);
      clear("measure", name);
    }
    clearResourceTimings() {
      check(this);
      clear("resource");
    }
    setResourceTimingBufferSize(size) {
      check(this);
      idl.requiredArguments(arguments.length, 1, "Performance.setResourceTimingBufferSize");
      c["unsigned long"](size);
    }
    getEntries() {
      check(this);
      return entries();
    }
    getEntriesByType(type) {
      check(this);
      idl.requiredArguments(arguments.length, 1, "Performance.getEntriesByType");
      return entries(undefined, c.DOMString(type));
    }
    getEntriesByName(name, type = undefined) {
      check(this);
      idl.requiredArguments(arguments.length, 1, "Performance.getEntriesByName");
      return entries(c.DOMString(name), type === undefined ? undefined : c.DOMString(type));
    }
    toJSON() {
      check(this);
      return { timeOrigin: this.timeOrigin };
    }
  }
  for (const ctor of [PerformanceEntry, PerformanceMark, PerformanceMeasure, Performance])
    idl.configureInterface(ctor);
  return { performance: new Performance(token) };
})();
