// Test only. Save the rejected module as the next deployment to restore.
import std;
import os;
import platform.process;
import sqlite.host;
import dd_storage;

fn main() {
    var source: u8[>..] = [];
    if !file_exists("expiry/control.db") || !read_file("startup.js", source) {
        write_stderr("Missing restart fixture\n");
        process::exit(1);
        return;
    }
    var store = DdStorage { control_db: dd_db_open("expiry/control.db") };
    if store.control_db < 0 { process::exit(1); return; }
    let saved = ctrl_save_deployment(store, "startup", source[..], "{\"public\":true}",
                                     "[]", "[]", false, "", false, 0, "offline-fixture");
    dd_db_close(store.control_db);
    if !saved {
        write_stderr("Could not save restart fixture\n");
        process::exit(1);
    }
}
