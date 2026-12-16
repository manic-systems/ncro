//! How ncro talks to its upstreams. Each configured upstream gets one
//! [`Backend`], chosen by the scheme of its URL and shared by every caller.

mod http;
mod s3;

use std::{sync::Arc, time::Duration};

use aws_credential_types::provider::error::CredentialsError;
use aws_sigv4::http_request::SigningError;
use bytes::Bytes;
use dashmap::DashMap;
use flub::Error;
use ncro_config::{Location, UpstreamConfig};
use reqwest::{Method, StatusCode, header::HeaderMap};
use rustls::crypto::ring;

use crate::{
  http::{HttpBackend, RotatingClient},
  s3::S3Backend,
};

#[derive(Debug, Error)]
pub enum BackendError {
  #[error("build HTTP client for upstream {upstream}")]
  HttpClient {
    upstream: String,
    source:   reqwest::Error,
  },
  #[error("load AWS credentials for S3 upstream {upstream}")]
  Credentials {
    upstream: String,
    source:   CredentialsError,
  },
  #[error("sign S3 request to {url}")]
  Sign {
    url:    String,
    source: SigningError,
  },
  #[error(
    "S3 key {key:?} has a . or .. segment, which URL parsing would collapse"
  )]
  DotSegment { key: String },
  #[error("request to {url}")]
  Request {
    url:    String,
    source: reqwest::Error,
  },
  #[error("{url} returned {status}")]
  Status { url: String, status: StatusCode },
  #[error("read body from {url}")]
  Body {
    url:    String,
    source: reqwest::Error,
  },
}

impl BackendError {
  /// Checks whether this error indicates the upstream itself cannot serve
  /// requests (network or client failures, 429, or 503), rather than a single
  /// failing request.
  ///
  /// # Returns
  ///
  /// `true` if the upstream should be treated as unavailable.
  #[must_use]
  pub fn upstream_unavailable(&self) -> bool {
    match self {
      Self::HttpClient { .. } | Self::Credentials { .. } => true,
      Self::Request { source, .. } => !source.is_builder(),
      Self::Body { source, .. } => !source.is_decode(),
      Self::Status { status, .. } => {
        matches!(
          *status,
          StatusCode::TOO_MANY_REQUESTS | StatusCode::SERVICE_UNAVAILABLE
        )
      },
      Self::Sign { .. } | Self::DotSegment { .. } => false,
    }
  }
}

/// The statuses Nix's binary cache store treats as a missing file. S3 answers
/// 403 for a missing key when the bucket cannot be listed.
const fn is_miss_status(status: StatusCode) -> bool {
  matches!(
    status,
    StatusCode::NOT_FOUND | StatusCode::FORBIDDEN | StatusCode::GONE
  )
}

fn object_or_miss(
  resp: reqwest::Response,
  url: String,
) -> Result<Option<reqwest::Response>, BackendError> {
  match resp.status() {
    status if is_miss_status(status) => Ok(None),
    status if status.is_success() => Ok(Some(resp)),
    status => Err(BackendError::Status { url, status }),
  }
}

pub enum Backend {
  Http(HttpBackend),
  S3(Box<S3Backend>),
}

impl Backend {
  /// Sends `method` for `path`, which starts with `/`. A missing object is
  /// `None`.
  ///
  /// # Errors
  ///
  /// Fails when the upstream can't be reached or answers with any other
  /// non-success status.
  pub async fn send(
    &self,
    method: Method,
    path: &str,
    headers: HeaderMap,
    timeout: Option<Duration>,
  ) -> Result<Option<reqwest::Response>, BackendError> {
    match self {
      Self::Http(backend) => backend.send(method, path, headers, timeout).await,
      Self::S3(backend) => backend.send(method, path, headers, timeout).await,
    }
  }

  /// Fetches the whole object at `path`.
  ///
  /// # Errors
  ///
  /// Fails like [`Backend::send`], or when the body can't be read.
  pub async fn get_bytes(
    &self,
    path: &str,
    headers: HeaderMap,
    timeout: Option<Duration>,
  ) -> Result<Option<Bytes>, BackendError> {
    let Some(resp) = self.send(Method::GET, path, headers, timeout).await?
    else {
      return Ok(None);
    };
    let url = resp.url().to_string();
    let bytes = resp
      .bytes()
      .await
      .map_err(|source| BackendError::Body { url, source })?;
    Ok(Some(bytes))
  }

  #[must_use]
  pub const fn kind(&self) -> &'static str {
    match self {
      Self::Http(_) => "http",
      Self::S3(_) => "s3",
    }
  }

  #[must_use]
  pub const fn is_authenticated(&self) -> bool {
    match self {
      Self::Http(backend) => backend.is_authenticated(),
      Self::S3(_) => false,
    }
  }
}

/// Every registered upstream's backend, shared by the router, prober and
/// server so each upstream's clients and credentials exist once.
#[derive(Clone)]
pub struct Upstreams {
  backends: Arc<DashMap<String, Arc<Backend>>>,
  http:     RotatingClient,
}

impl Upstreams {
  /// # Errors
  ///
  /// Fails when the shared HTTP client can't be built.
  pub fn new() -> Result<Self, reqwest::Error> {
    let _ = ring::default_provider().install_default();

    Ok(Self {
      backends: Arc::default(),
      http:     RotatingClient::new(http::client_builder)?,
    })
  }

  pub fn register(&self, upstream: &UpstreamConfig) {
    let backend = match &upstream.location {
      Location::Http => {
        Backend::Http(HttpBackend::new(
          upstream.url.clone(),
          self.http.clone(),
          upstream.username.clone(),
          upstream.password.clone(),
        ))
      },
      Location::S3(config) => {
        Backend::S3(Box::new(S3Backend::new(
          upstream.url.clone(),
          config.clone(),
        )))
      },
    };
    self
      .backends
      .insert(upstream.url.clone(), Arc::new(backend));
  }

  /// The backend registered for `url`, or plain unauthenticated HTTP for
  /// upstreams that were never configured, like discovered peers.
  #[must_use]
  pub fn get(&self, url: &str) -> Arc<Backend> {
    self.backends.get(url).map_or_else(
      || {
        Arc::new(Backend::Http(HttpBackend::new(
          url.to_string(),
          self.http.clone(),
          String::new(),
          None,
        )))
      },
      |backend| Arc::clone(&backend),
    )
  }
}

#[cfg(test)]
mod tests {
  #![expect(clippy::unwrap_used, reason = "Fine in tests")]
  use std::net::TcpListener;

  use reqwest::{Method, StatusCode, header::HeaderMap};

  use super::{BackendError, Upstreams, is_miss_status};

  fn status_error(status: StatusCode) -> BackendError {
    BackendError::Status {
      url: String::new(),
      status,
    }
  }

  #[test]
  fn missing_object_statuses_match_nix() {
    for status in [
      StatusCode::NOT_FOUND,
      StatusCode::FORBIDDEN,
      StatusCode::GONE,
    ] {
      assert!(is_miss_status(status), "{status}");
    }
    for status in [
      StatusCode::OK,
      StatusCode::UNAUTHORIZED,
      StatusCode::INTERNAL_SERVER_ERROR,
      StatusCode::BAD_GATEWAY,
    ] {
      assert!(!is_miss_status(status), "{status}");
    }
  }

  #[test]
  fn only_back_off_statuses_make_an_answering_upstream_unavailable() {
    for status in [
      StatusCode::TOO_MANY_REQUESTS,
      StatusCode::SERVICE_UNAVAILABLE,
    ] {
      assert!(status_error(status).upstream_unavailable(), "{status}");
    }
    for status in [
      StatusCode::UNAUTHORIZED,
      StatusCode::INTERNAL_SERVER_ERROR,
      StatusCode::BAD_GATEWAY,
      StatusCode::GATEWAY_TIMEOUT,
    ] {
      assert!(!status_error(status).upstream_unavailable(), "{status}");
    }
  }

  #[tokio::test]
  async fn refused_connection_makes_upstream_unavailable() {
    let addr = TcpListener::bind("127.0.0.1:0")
      .unwrap()
      .local_addr()
      .unwrap();
    let err = Upstreams::new()
      .unwrap()
      .get(&format!("http://{addr}"))
      .send(Method::HEAD, "/nix-cache-info", HeaderMap::new(), None)
      .await
      .unwrap_err();
    assert!(err.upstream_unavailable());
  }
}
