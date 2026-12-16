fn main() {
    let root = std::path::Path::new(env!("CARGO_MANIFEST_DIR"));
    let resources = root.join("../../protocols/generated/runtime/resources");
    for (key, file) in [
        ("CORDIS_RUNTIME_SCHEMA", "schema.base64"),
        ("CORDIS_STANDARD_DATA", "standard_data.rs"),
    ] {
        let path = resources.join(file);
        println!("cargo:rerun-if-changed={}", path.display());
        println!("cargo:rustc-env={key}={}", path.display());
    }
}
