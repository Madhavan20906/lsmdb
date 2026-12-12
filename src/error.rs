//! Error type shared by every layer of the engine.

use std::fmt;

/// All fallible operations return this error. It is `Clone` so that a
/// background failure can be stored once and handed to every later caller.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Error {
    /// An operating-system level I/O failure (or a simulated one).
    Io(String),
    /// On-disk data failed a checksum or could not be decoded.
    Corruption(String),
    /// The caller passed something the engine cannot accept.
    InvalidArgument(String),
    /// The database has been closed or poisoned by an earlier failure.
    Closed,
}

impl fmt::Display for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Error::Io(m) => write!(f, "io error: {m}"),
            Error::Corruption(m) => write!(f, "corruption: {m}"),
            Error::InvalidArgument(m) => write!(f, "invalid argument: {m}"),
            Error::Closed => write!(f, "database closed"),
        }
    }
}

impl std::error::Error for Error {}

impl From<std::io::Error> for Error {
    fn from(e: std::io::Error) -> Self {
        Error::Io(e.to_string())
    }
}

pub type Result<T> = std::result::Result<T, Error>;

pub(crate) fn corruption<T>(msg: impl Into<String>) -> Result<T> {
    Err(Error::Corruption(msg.into()))
}
