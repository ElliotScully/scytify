//! Headless listening server for Scytify. See `scytify-server help`.
use scytify::backend::server;
use std::path::PathBuf;

const HELP: &str = "\
scytify-server: records Spotify listening from every device and shares it with Scytify.

Usage: scytify-server [--data DIR] <command>

Commands:
  run                         Watch Spotify and sync listening (the service runs this)
  login --client-id ID        Start signing in; prints a page to open in a browser
  login --callback URL        Finish signing in with the address the browser ended on
  join CODE                   Join the listening sync of the device showing link code CODE
  status                      Show sign-in, sync devices and recorded listening

DIR defaults to $XDG_DATA_HOME/scytify-server (~/.local/share/scytify-server).
";

fn main() {
    env_logger::Builder::from_env(env_logger::Env::default().default_filter_or("scytify=info"))
        .init();
    let mut args: Vec<String> = std::env::args().skip(1).collect();
    let dir = match args.iter().position(|a| a == "--data") {
        Some(at) if at + 1 < args.len() => {
            let dir = PathBuf::from(args.remove(at + 1));
            args.remove(at);
            Some(dir)
        }
        Some(_) => fail("--data needs a directory"),
        None => server::default_dir(),
    }
    .unwrap_or_else(|| fail("no data directory; pass --data DIR"));
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
        .unwrap_or_else(|e| fail(&e.to_string()));
    let args: Vec<&str> = args.iter().map(String::as_str).collect();
    let result = runtime.block_on(async {
        match args.as_slice() {
            ["run"] => server::run(&dir).await,
            ["login", "--client-id", id] => server::login_begin(&dir, id).map(|url| {
                println!("Open this page, approve, then copy the address your browser ends on");
                println!("(it fails to load; that's expected) and run:");
                println!("  scytify-server login --callback '<address>'\n\n{url}");
            }),
            ["login", "--callback", callback] => server::login_finish(&dir, callback)
                .await
                .map(|user| println!("Signed in as {user}. Restart the service to use it now.")),
            ["join", code] => server::join(&dir, code)
                .await
                .map(|()| println!("Joined. Listening syncs once the service runs.")),
            ["status"] => server::status(&dir).map(|status| print!("{status}")),
            ["help" | "--help" | "-h"] | [] => {
                print!("{HELP}");
                Ok(())
            }
            _ => Err(format!("unknown command\n\n{HELP}")),
        }
    });
    if let Err(error) = result {
        fail(&error);
    }
}

fn fail(message: &str) -> ! {
    eprintln!("scytify-server: {message}");
    std::process::exit(1)
}
