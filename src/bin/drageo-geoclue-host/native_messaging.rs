use std::io::{self, Read, Write};

use serde::{Deserialize, Serialize};

use crate::geoclue::Position;

const MAX_REQUEST_BYTES: u32 = 64 * 1024;

#[derive(Deserialize)]
#[serde(tag = "action", rename_all = "snake_case")]
pub(crate) enum Request {
    GetLocation,
}

#[derive(Serialize)]
#[serde(tag = "status", rename_all = "snake_case")]
pub(crate) enum Response {
    Ok {
        #[serde(flatten)]
        position: Position,
    },
    Error {
        message: String,
    },
}

pub(crate) fn read_request(mut input: impl Read) -> io::Result<Option<Request>> {
    let mut length = [0_u8; 4];
    let [first, remaining @ ..] = &mut length;
    loop {
        match input.read(std::slice::from_mut(first)) {
            Ok(0) => return Ok(None),
            Err(error) if error.kind() == io::ErrorKind::Interrupted => continue,
            result => {
                result?;
                break;
            }
        }
    }
    input.read_exact(remaining)?;

    let length = u32::from_ne_bytes(length);
    if length > MAX_REQUEST_BYTES {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "message exceeds the request size limit",
        ));
    }
    let mut payload = vec![0_u8; length as usize];
    input.read_exact(&mut payload)?;
    serde_json::from_slice(&payload)
        .map(Some)
        .map_err(|error| io::Error::new(io::ErrorKind::InvalidData, error))
}

pub(crate) fn write_response(mut output: impl Write, response: &Response) -> io::Result<()> {
    let payload = serde_json::to_vec(response)?;
    let length = u32::try_from(payload.len()).map_err(io::Error::other)?;
    output.write_all(&length.to_ne_bytes())?;
    output.write_all(&payload)?;
    output.flush()
}
