// Design §3.10 (BR08-EX3): a release artifact never carries the fixture
// authenticator. `debug_assertions` is configured per profile, so a release
// build can enable it and compile the fixture past the in-source
// `cfg(not(debug_assertions))` guard; this script refuses the profile itself,
// before the crate compiles. Same check and message as
// `crates/opendb-node/build.rs`.
fn main() {
    println!("cargo::rerun-if-changed=build.rs");
    println!("cargo::rerun-if-env-changed=OPENDB_SHIPPING_BUILD");
    let fixture = std::env::var_os("CARGO_FEATURE_TEST_FORWARD_AUTH").is_some();
    let release = std::env::var("PROFILE").as_deref() == Ok("release");
    // The marker names the artifact that ships (see the Makefile build
    // targets), so it is refused with the fixture under any profile.
    let shipping = std::env::var_os("OPENDB_SHIPPING_BUILD").is_some();
    assert!(
        !(fixture && (release || shipping)),
        "a release build cannot enable test-forward-auth"
    );
}
