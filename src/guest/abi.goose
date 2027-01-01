namespace guest;

// Allow one additional MiB for the Scriptw compiler's tables and web modules.
const SNAPSHOT_LIMIT: u64 = 3 << 20;

// Private ABI between the threaded host and the embedded Goose wtime library.
// Calls carry eight words. Word zero holds the fuel balance, the remaining
// words hold either one result or the arguments of a suspended host call.
const OPEN: i64 = 0;
const CLOSE: i64 = 1;
const RESET: i64 = 2;
const READ: i64 = 3;
const WRITE: i64 = 4;
const RESUME: i64 = 7;
const INIT: i64 = 8;
const ALLOC: i64 = 9;
const FETCH: i64 = 10;
const RESULT: i64 = 11;
const STATE: i64 = 12;
const CAN_REUSE: i64 = 13;
const OPEN_IMAGE: i64 = 14;
const COPY_IMAGE: i64 = 15;
// A parked worker is a page-aligned file holding machine code, linear memory
// and the Store frame as they stood after initialization.
const PARK: i64 = 19;
const PARK_IMAGE: i64 = 20;
const PARK_LOAD: i64 = 21;
const PARK_UNLOAD: i64 = 22;
const PARK_OPEN: i64 = 23;
// Drop an instance's private pages after its response has been published.
const PARK_CLEAR: i64 = 24;
// Compiled bodies of the runtime that every worker shares. Loading an empty
// slice records them during the next compile instead.
const BODIES_LOAD: i64 = 25;
const BODIES_SAVE: i64 = 26;
// Describe the memory of an idle instance, and point a restored one at the
// interrupt word of its new lane.
const PAUSE_LAYOUT: i64 = 27;
const PAUSE_WAKE: i64 = 28;
// The first and last address of a module's machine code.
const CODE_RANGE: i64 = 29;
// Whether new machine code can use AVX2 and BMI.
const REGISTERS: i64 = 30;

// Positive events 1..4 use the same IDs as script_host.
const BRIDGE: i64 = 5;
const TRAP: i64 = -1;
const FUEL: i64 = -2;
