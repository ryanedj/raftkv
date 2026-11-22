fn main() {
    // Reads FAILPOINTS, only in a build with the fail points
    #[cfg(feature = "failpoints")]
    let _failpoints = fail::FailScenario::setup();
    if let Err(error) = maelstrom::Runtime::init(node::run()) {
        eprintln!("{error}");
        std::process::exit(1);
    }
}
