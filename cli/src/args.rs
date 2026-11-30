// Copyright 2025 TiDB Cloud
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

use std::collections::BTreeMap;

use anyhow::{anyhow, Result};
use lake_client::SensitiveString;
use percent_encoding::{percent_decode_str, utf8_percent_encode, NON_ALPHANUMERIC};

#[derive(Debug, Clone, PartialEq, Default)]
pub struct ConnectionArgs {
    pub host: String,
    pub port: Option<u16>,
    pub user: String,
    pub password: SensitiveString,
    pub database: Option<String>,
    pub args: BTreeMap<String, String>,
}

impl ConnectionArgs {
    pub fn configure_tls(&mut self, tls: Option<bool>) {
        if let Some(tls) = tls {
            self.args.insert(
                "sslmode".to_string(),
                if tls { "enable" } else { "disable" }.to_string(),
            );
        }
    }

    pub fn get_dsn(self) -> Result<String> {
        let mut dsn = url::Url::parse("lake://")?;
        dsn.set_host(Some(&self.host))?;
        _ = dsn.set_port(self.port);
        _ = dsn.set_username(&self.user);
        let password = utf8_percent_encode(self.password.inner(), NON_ALPHANUMERIC).to_string();
        _ = dsn.set_password(Some(&password));
        if let Some(database) = self.database {
            dsn.set_path(&database);
        }
        let mut query = url::form_urlencoded::Serializer::new(String::new());
        if !self.args.is_empty() {
            for (k, v) in self.args {
                query.append_pair(&k, &v);
            }
        }
        dsn.set_query(Some(&query.finish()));
        Ok(dsn.to_string())
    }

    pub fn from_dsn(dsn: &str) -> Result<Self> {
        let u = url::Url::parse(dsn)?;
        // Unlike the driver, the CLI also accepts bare http:// and https:// for
        // backward compatibility. get_dsn rewrites them to lake://, so validate
        // the original scheme here before that rewrite.
        if !matches!(
            u.scheme(),
            "lake"
                | "lake+http"
                | "lake+https"
                | "databend"
                | "databend+http"
                | "databend+https"
                | "http"
                | "https"
        ) {
            return Err(anyhow!("Unsupported scheme: {}", u.scheme()));
        }
        let mut args = BTreeMap::new();
        if let Some(query) = u.query() {
            for (k, v) in url::form_urlencoded::parse(query.as_bytes()) {
                args.insert(k.to_string(), v.to_string());
            }
        }
        let host = u.host_str().ok_or(anyhow!("missing host"))?.to_string();
        let port = u.port();
        let user = u.username().to_string();
        let password = u.password().unwrap_or_default();
        let password = percent_decode_str(password).decode_utf8()?.to_string();
        let password = SensitiveString::from(password);
        let database = u.path().strip_prefix('/').map(|s| s.to_string());
        Ok(Self {
            host,
            port,
            user,
            password,
            database,
            args,
        })
    }
}

#[cfg(test)]
mod test {
    use super::*;

    #[test]
    fn parse_dsn() -> Result<()> {
        let dsn = "lake://username:3a%40SC%28nYE%25a1k%3D%7B%7BR@app.lake.tidbcloud.com/test?wait_time_secs=10&query_result_format=arrow&warehouse=wh&sslmode=disable";
        let args = ConnectionArgs::from_dsn(dsn)?;
        let password_str = "3a@SC(nYE%a1k={{R";
        assert_eq!(args.password.inner(), password_str);
        let expected = ConnectionArgs {
            host: "app.lake.tidbcloud.com".to_string(),
            port: None,
            user: "username".to_string(),
            password: SensitiveString::from(password_str),
            database: Some("test".to_string()),
            args: {
                let mut args = BTreeMap::new();
                args.insert("wait_time_secs".to_string(), "10".to_string());
                args.insert("query_result_format".to_string(), "arrow".to_string());
                args.insert("warehouse".to_string(), "wh".to_string());
                args.insert("sslmode".to_string(), "disable".to_string());
                args
            },
        };
        assert_eq!(args, expected);
        Ok(())
    }

    #[test]
    fn normalizes_bare_http_schemes_for_the_driver() -> Result<()> {
        for (dsn, expected) in [
            (
                "http://localhost:8000/default?sslmode=disable",
                "lake://localhost:8000/default?sslmode=disable",
            ),
            (
                "https://example.com/default?sslmode=enable",
                "lake://example.com/default?sslmode=enable",
            ),
        ] {
            assert_eq!(ConnectionArgs::from_dsn(dsn)?.get_dsn()?, expected);
        }
        Ok(())
    }

    #[test]
    fn rejects_removed_transport_schemes() {
        for scheme in [
            "lake+flight",
            "lake+grpc",
            "databend+flight",
            "databend+grpc",
        ] {
            let err = ConnectionArgs::from_dsn(&format!("{scheme}://localhost")).unwrap_err();
            assert_eq!(err.to_string(), format!("Unsupported scheme: {scheme}"));
        }
    }

    #[test]
    fn format_dsn() -> Result<()> {
        let password_str = "3a@SC(nYE%a1k={{R";
        let args = ConnectionArgs {
            host: "app.lake.tidbcloud.com".to_string(),
            port: Some(443),
            user: "username".to_string(),
            password: SensitiveString::from(password_str),
            database: Some("test".to_string()),
            args: {
                let mut args = BTreeMap::new();
                args.insert("wait_time_secs".to_string(), "10".to_string());
                args.insert("query_result_format".to_string(), "arrow".to_string());
                args.insert("warehouse".to_string(), "wh".to_string());
                args.insert("sslmode".to_string(), "disable".to_string());
                args
            },
        };
        let dsn = args.get_dsn()?;
        let expected = "lake://username:3a%40SC%28nYE%25a1k%3D%7B%7BR@app.lake.tidbcloud.com:443/test?query_result_format=arrow&sslmode=disable&wait_time_secs=10&warehouse=wh";
        assert_eq!(dsn, expected);
        Ok(())
    }
}
