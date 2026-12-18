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
const SNAPSHOT: i64 = 5;
const RESTORE: i64 = 6;
const RESUME: i64 = 7;
const INIT: i64 = 8;
const ALLOC: i64 = 9;
const FETCH: i64 = 10;
const RESULT: i64 = 11;
const STATE: i64 = 12;
const CAN_REUSE: i64 = 13;
const OPEN_IMAGE: i64 = 14;
const COPY_IMAGE: i64 = 15;
const SEED: i64 = 16;
const ADOPT: i64 = 17;
const CLONE: i64 = 18;

// Positive events 1..4 use the same IDs as script_host.
const BRIDGE: i64 = 5;
const TRAP: i64 = -1;
const FUEL: i64 = -2;
