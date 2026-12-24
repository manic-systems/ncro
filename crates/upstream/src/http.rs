use std::{
  env,
  fs,
  path::Path,
  sync::{Arc, Mutex, PoisonError},
  time::{Duration, Instant},
};

use reqwest::{Certificate, ClientBuilder, Method, header::HeaderMap};
use tracing::warn;

use crate::{BackendError, object_or_miss};

const MAX_CLIENT_AGE: Duration = Duration::from_mins(1);
const USER_AGENT: &str = concat!(
  "ncro/",
  env!("CARGO_PKG_VERSION"),
  " (+",
  env!("CARGO_PKG_REPOSITORY"),
  ")"
);

pub fn client_builder() -> ClientBuilder {
  let builder = reqwest::Client::builder().user_agent(USER_AGENT);
  let Some(path) = env::var_os("SSL_CERT_FILE").filter(|v| !v.is_empty())
  else {
    return builder;
  };
  with_extra_ca_file(builder, Path::new(&path))
}

fn with_extra_ca_file(builder: ClientBuilder, path: &Path) -> ClientBuilder {
  match fs::read(path) {
    Ok(pem) => {
      match Certificate::from_pem_bundle(&pem) {
        Ok(certs) => builder.tls_certs_merge(certs),
        Err(err) => {
          warn!(
            path = %path.display(),
            %err,
            "ignoring invalid SSL_CERT_FILE"
          );
          builder
        },
      }
    },
    Err(err) => {
      warn!(
        path = %path.display(),
        %err,
        "ignoring unreadable SSL_CERT_FILE"
      );
      builder
    },
  }
}

/// A reqwest client rebuilt every [`MAX_CLIENT_AGE`].
#[derive(Clone)]
pub struct RotatingClient {
  build:   fn() -> ClientBuilder,
  current: Arc<Mutex<Built>>,
}

struct Built {
  at:     Instant,
  client: reqwest::Client,
}

impl RotatingClient {
  pub fn new(build: fn() -> ClientBuilder) -> reqwest::Result<Self> {
    let client = build().build()?;
    Ok(Self {
      build,
      current: Arc::new(Mutex::new(Built {
        at: Instant::now(),
        client,
      })),
    })
  }

  pub(crate) fn client(
    &self,
    upstream: &str,
  ) -> Result<reqwest::Client, BackendError> {
    let mut current =
      self.current.lock().unwrap_or_else(PoisonError::into_inner);
    if current.at.elapsed() >= MAX_CLIENT_AGE {
      let client = (self.build)().build().map_err(|source| {
        BackendError::HttpClient {
          upstream: upstream.to_owned(),
          source,
        }
      })?;
      *current = Built {
        at: Instant::now(),
        client,
      };
    }
    Ok(current.client.clone())
  }
}

/// A Nix binary cache served over HTTP, with optional basic auth.
pub struct HttpBackend {
  url:      String,
  client:   RotatingClient,
  username: String,
  password: Option<String>,
}

impl HttpBackend {
  pub(crate) const fn new(
    url: String,
    client: RotatingClient,
    username: String,
    password: Option<String>,
  ) -> Self {
    Self {
      url,
      client,
      username,
      password,
    }
  }

  pub(crate) const fn is_authenticated(&self) -> bool {
    !self.username.is_empty()
  }

  pub(crate) async fn send(
    &self,
    method: Method,
    path: &str,
    headers: HeaderMap,
    timeout: Option<Duration>,
  ) -> Result<Option<reqwest::Response>, BackendError> {
    let client = self.client.client(&self.url)?;
    let url = format!("{}{path}", self.url);
    let mut req = client.request(method, &url).headers(headers);
    if self.is_authenticated() {
      req = req.basic_auth(&self.username, self.password.as_ref());
    }
    if let Some(timeout) = timeout {
      req = req.timeout(timeout);
    }

    let resp = req.send().await.map_err(|source| {
      BackendError::Request {
        url: url.clone(),
        source,
      }
    })?;
    object_or_miss(resp, url)
  }
}
