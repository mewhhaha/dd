namespace process;

// Returning through the launcher lets wtime release stores and flush output.
extern fn exit(code: i64) = "process_exit";
extern fn interrupted() -> bool = "posix_interrupted";
