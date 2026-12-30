//! `malachi-tui`: a Malachi node's console, in a terminal.

mod version;

fn main() {
    println!("malachi-tui {}", version::version());
}
