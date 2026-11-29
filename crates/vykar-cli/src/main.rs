use std::process::ExitCode;

#[cfg(all(target_os = "linux", target_env = "gnu"))]
mod allocator;

// Startup tuning for the mimalloc allocator below. Also compiled into the Linux
// test build so CI (which builds no musl target) pins the option indices.
#[cfg(any(target_env = "musl", all(test, target_os = "linux")))]
#[cfg_attr(not(target_env = "musl"), allow(dead_code))]
mod mimalloc_tuning;

// musl's built-in allocator has a single global lock, which serialises the
// chunking and upload threads. mimalloc removes that bottleneck on the static
// Linux builds; every other target keeps the system allocator.
#[cfg(target_env = "musl")]
#[global_allocator]
static ALLOC: mimalloc::MiMalloc = mimalloc::MiMalloc;

fn main() -> ExitCode {
    #[cfg(all(target_os = "linux", target_env = "gnu"))]
    allocator::configure();
    #[cfg(target_env = "musl")]
    mimalloc_tuning::configure();

    vykar_cli::run()
}
