//! Bounded loopback commands for the example.

use std::{
    io::{self, Read, Write},
    net::{TcpListener, TcpStream},
    path::Path,
    thread,
    time::{Duration, Instant},
};

use rafter::NodeId;

use crate::{
    client_address,
    kv::{validate_token, MAX_TOKEN_BYTES},
    replica::{Replica, CLIENT_DEADLINE, LOOP_PAUSE},
    Result,
};

const MAX_REQUEST_BYTES: usize = 2 * MAX_TOKEN_BYTES + 128;
const MAX_RESPONSE_BYTES: usize = 16 * 1024;
const REQUEST_TIMEOUT: Duration = Duration::from_millis(250);
const RESPONSE_TIMEOUT: Duration = CLIENT_DEADLINE.saturating_add(Duration::from_secs(1));

enum Request<'a> {
    Status,
    Diagnostics,
    Drain,
    DrainStatus,
    Resume,
    Transfer(NodeId),
    Put(&'a str, &'a str),
    Get(&'a str),
    Compact,
    Stop,
}

impl<'a> Request<'a> {
    fn parse(words: &[&'a str]) -> io::Result<Self> {
        match words {
            ["status"] => Ok(Self::Status),
            ["diagnostics"] => Ok(Self::Diagnostics),
            ["drain"] => Ok(Self::Drain),
            ["drain-status"] => Ok(Self::DrainStatus),
            ["resume"] => Ok(Self::Resume),
            ["transfer", target] => {
                let target = target.parse().map(NodeId).map_err(|_| {
                    io::Error::new(io::ErrorKind::InvalidInput, "invalid transfer target")
                })?;
                if !crate::NODE_IDS.contains(&target) {
                    return Err(io::Error::new(
                        io::ErrorKind::InvalidInput,
                        "transfer target is outside the starter cluster",
                    ));
                }
                Ok(Self::Transfer(target))
            }
            ["put", key, value] => {
                validate_token(key)?;
                validate_token(value)?;
                Ok(Self::Put(key, value))
            }
            ["get", key] => {
                validate_token(key)?;
                Ok(Self::Get(key))
            }
            ["compact"] => Ok(Self::Compact),
            ["stop"] => Ok(Self::Stop),
            _ => Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "expected status, diagnostics, drain, drain-status, resume, transfer NODE, put KEY VALUE, get KEY, compact, or stop",
            )),
        }
    }
}

pub(crate) fn serve(root: &Path, node_id: NodeId, base: u16) -> Result<()> {
    let address = client_address(base, node_id);
    let listener = TcpListener::bind(address)?;
    listener.set_nonblocking(true)?;
    let mut replica = Replica::open(root, node_id, base)?;
    eprintln!("node {} ready at {address}", node_id.0);
    loop {
        replica.advance()?;
        match listener.accept() {
            Ok((mut stream, _)) => {
                stream.set_nonblocking(false)?;
                if process(&mut replica, &mut stream)? {
                    return replica.shutdown();
                }
            }
            Err(error) if error.kind() == io::ErrorKind::WouldBlock => thread::sleep(LOOP_PAUSE),
            Err(error) if error.kind() == io::ErrorKind::Interrupted => {}
            Err(error) => return Err(error.into()),
        }
    }
}

pub(crate) fn client(node_id: NodeId, base: u16, words: &[String]) -> Result<()> {
    let parts: Vec<_> = words.iter().map(String::as_str).collect();
    Request::parse(&parts)?;
    let mut stream = TcpStream::connect_timeout(&client_address(base, node_id), REQUEST_TIMEOUT)?;
    stream.set_write_timeout(Some(REQUEST_TIMEOUT))?;
    writeln!(stream, "{}", parts.join(" "))?;
    let response = read_line(&mut stream, RESPONSE_TIMEOUT, MAX_RESPONSE_BYTES)?;
    if let Some(error) = response.strip_prefix("ERR ") {
        return Err(io::Error::other(error).into());
    }
    if !response.starts_with("OK ") {
        return Err(io::Error::new(io::ErrorKind::InvalidData, "unexpected response").into());
    }
    println!("{response}");
    Ok(())
}

fn process(replica: &mut Replica, stream: &mut TcpStream) -> Result<bool> {
    let line = read_line(stream, REQUEST_TIMEOUT, MAX_REQUEST_BYTES);
    let response = match line.as_deref() {
        Ok(line) => {
            let words: Vec<_> = line.split_ascii_whitespace().collect();
            match Request::parse(&words) {
                Ok(Request::Status) => replica.status()?,
                Ok(Request::Diagnostics) => replica
                    .diagnostics()
                    .unwrap_or_else(|error| format!("ERR diagnostics: {error}")),
                Ok(Request::Drain) => replica
                    .admission(Some(true))
                    .unwrap_or_else(|error| format!("ERR drain: {error}")),
                Ok(Request::DrainStatus) => replica
                    .admission(None)
                    .unwrap_or_else(|error| format!("ERR drain status: {error}")),
                Ok(Request::Resume) => replica
                    .admission(Some(false))
                    .unwrap_or_else(|error| format!("ERR resume: {error}")),
                Ok(Request::Transfer(target)) => replica
                    .transfer(target)
                    .unwrap_or_else(|error| format!("ERR transfer: {error}")),
                Ok(Request::Put(key, value)) => replica.put(key.to_owned(), value.to_owned())?,
                Ok(Request::Get(key)) => replica.get(key.to_owned())?,
                Ok(Request::Compact) => replica.compact()?,
                Ok(Request::Stop) => {
                    respond(stream, "OK stop");
                    return Ok(true);
                }
                Err(error) => format!("ERR {error}"),
            }
        }
        Err(error) => format!("ERR {error}"),
    };
    respond(stream, &response);
    Ok(false)
}

fn respond(stream: &mut TcpStream, response: &str) {
    let response = response.replace(['\r', '\n'], " ");
    if let Err(error) = stream
        .set_write_timeout(Some(REQUEST_TIMEOUT))
        .and_then(|()| writeln!(stream, "{response}"))
    {
        eprintln!("control response failed: {error}");
    }
}

fn read_line(stream: &mut TcpStream, timeout: Duration, maximum: usize) -> io::Result<String> {
    let deadline = Instant::now() + timeout;
    let mut input = Vec::new();
    let mut buffer = [0; 512];
    loop {
        let remaining = deadline.saturating_duration_since(Instant::now());
        if remaining.is_zero() {
            return Err(io::Error::new(io::ErrorKind::TimedOut, "line timed out"));
        }
        stream.set_read_timeout(Some(remaining))?;
        let count = stream.read(&mut buffer)?;
        if count == 0 {
            return Err(io::Error::new(
                io::ErrorKind::UnexpectedEof,
                "incomplete line",
            ));
        }
        let chunk = &buffer[..count];
        let line_end = chunk.iter().position(|byte| *byte == b'\n');
        let body = &chunk[..line_end.unwrap_or(chunk.len())];
        if input.len() + body.len() > maximum {
            return Err(io::Error::new(io::ErrorKind::InvalidData, "line too long"));
        }
        input.extend_from_slice(body);
        if line_end.is_some() {
            return String::from_utf8(input)
                .map_err(|error| io::Error::new(io::ErrorKind::InvalidData, error));
        }
    }
}
