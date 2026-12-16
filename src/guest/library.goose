// Built with wtime's private Linux embedding linker, outside dd's C target.
// Only compiler-generated Scriptw modules with a validated dd_bridge tag
// reach this entry point. No guest can request native pointer imports.
import guest.driver;
fn main() {}
