fn main() {
    if let Err(error) = maelstrom::Runtime::init(node::run()) {
        eprintln!("{error}");
        std::process::exit(1);
    }
}
