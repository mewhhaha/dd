namespace process;

extern fn install_signals() = "posix_signals";
extern fn exit(code: i64) = "process_exit";
extern fn interrupted() -> bool = "posix_interrupted";
extern fn file_id(path: const u8[:], dst: u8[:]) -> bool = "posix_file_id";
