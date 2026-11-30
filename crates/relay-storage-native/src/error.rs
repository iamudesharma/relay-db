use std::fmt;

pub type Result<T> = std::result::Result<T, Error>;

#[derive(Debug)]
pub enum Error {
    Io(std::io::Error),
    Corrupt(&'static str),
    Unsupported(&'static str),
    KeyTooLarge,
    ValueTooLarge,
    Overloaded,
    Poisoned,
    Closed,
    Conflict,
}

impl fmt::Display for Error {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Io(error) => write!(formatter, "I/O error: {error}"),
            Self::Corrupt(detail) => write!(formatter, "storage corruption: {detail}"),
            Self::Unsupported(detail) => write!(formatter, "unsupported: {detail}"),
            Self::KeyTooLarge => formatter.write_str("key does not fit in a page"),
            Self::ValueTooLarge => formatter.write_str("value does not fit in a page"),
            Self::Overloaded => formatter.write_str("commit queue is full"),
            Self::Poisoned => formatter.write_str("storage engine is poisoned after a failed sync"),
            Self::Closed => formatter.write_str("storage engine is closed"),
            Self::Conflict => formatter.write_str("transaction conflicts with committed state"),
        }
    }
}

impl std::error::Error for Error {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Io(error) => Some(error),
            _ => None,
        }
    }
}

impl From<std::io::Error> for Error {
    fn from(error: std::io::Error) -> Self {
        Self::Io(error)
    }
}

impl Error {
    pub fn is_storage_full(&self) -> bool {
        match self {
            Self::Io(error) => matches!(
                error.kind(),
                std::io::ErrorKind::StorageFull | std::io::ErrorKind::QuotaExceeded
            ),
            _ => false,
        }
    }
}
