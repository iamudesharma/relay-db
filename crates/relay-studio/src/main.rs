#![deny(unsafe_op_in_unsafe_fn)]

#[cfg(target_os = "macos")]
mod backend;
#[cfg(target_os = "macos")]
mod macos;

#[cfg(target_os = "macos")]
fn main() -> std::process::ExitCode {
    match macos::run() {
        Ok(()) => std::process::ExitCode::SUCCESS,
        Err(error) => {
            eprintln!("RelayDB Studio could not start. {error}");
            std::process::ExitCode::FAILURE
        }
    }
}

#[cfg(not(target_os = "macos"))]
fn main() -> std::process::ExitCode {
    eprintln!("RelayDB Studio requires macOS.");
    std::process::ExitCode::FAILURE
}
