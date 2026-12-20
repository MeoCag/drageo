mod geoclue;
mod native_messaging;

use std::io;

use native_messaging::Response;

#[tokio::main(flavor = "current_thread")]
async fn main() -> io::Result<()> {
    let response = match native_messaging::read_request(io::stdin().lock()) {
        Ok(None) => return Ok(()),
        Ok(Some(_)) => match geoclue::locate().await {
            Ok(position) => Response::Ok { position },
            Err(error) => Response::Error {
                message: format!("{error:#}"),
            },
        },
        Err(error) => Response::Error {
            message: format!("Invalid Native Messaging request: {error}"),
        },
    };

    native_messaging::write_response(io::stdout().lock(), &response)
}
