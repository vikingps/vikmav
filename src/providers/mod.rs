//! Adapters for the public OSV and PyPI endpoints.
pub mod osv;
pub mod pypi;
use crate::{Error, io::Request};
use reqwest::Url;
use serde_json::Value;

fn request(
    base: &str,
    segments: &[&str],
    json: Option<Value>,
    accept: &'static str,
) -> Result<Request, Error> {
    let mut url = Url::parse(base).map_err(|e| Error::Invalid(e.to_string()))?;
    let mut path = url
        .path_segments_mut()
        .map_err(|_| Error::Invalid("opaque base URL".into()))?;
    path.pop_if_empty();
    for s in segments {
        if *s == "." || *s == ".." {
            return Err(Error::Protocol("invalid path segment".into()));
        }
        path.push(s);
    }
    drop(path);
    Ok(Request {
        url,
        json,
        accept,
        if_none_match: None,
    })
}
