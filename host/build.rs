fn main() {
    println!("cargo:rerun-if-changed=native");
    let mut build = cc::Build::new();
    for (name, version) in [("libcurl", "7.85"), ("libcrypto", "3.0")] {
        let lib = pkg_config::Config::new()
            .atleast_version(version)
            .probe(name)
            .unwrap_or_else(|e| {
                panic!("install the development files for {name} >= {version}: {e}")
            });
        build.includes(lib.include_paths);
    }
    build
        .files(["native/posix.c", "native/curl.c", "native/crypto.c"])
        .std("c11")
        .compile("platform");
}
