namespace process;

extern fn install_signals() = "posix_signals";
extern fn exit(code: i64) = "process_exit";
extern fn cpus() -> i64 = "posix_cpus";
// Rename a file unless the new name is taken.
extern fn rename_new(from: const u8[:], to: const u8[:]) -> bool = "posix_rename_new";
extern fn interrupted() -> bool = "posix_interrupted";
extern fn file_id(path: const u8[:], dst: u8[:]) -> bool = "posix_file_id";
extern fn file_within(root_dir: const u8[:], file: const u8[:]) -> bool = "posix_file_within";
