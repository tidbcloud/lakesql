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

use crate::auth::{AccessTokenAuth, AccessTokenFileAuth, Auth, BasicAuth};
use crate::capability::Capability;
use crate::client_mgr::{GLOBAL_CLIENT_MANAGER, GLOBAL_RUNTIME};
use crate::global_cookie_store::GlobalCookieStore;
use crate::login::{decode_login_version, LoginRequest};
use crate::presign::{
    presign_upload_with_options, PresignMode, PresignOptions, PresignedResponse, Reader,
};
use crate::response::LoadResponse;
use crate::stage::StageLocation;
use crate::{
    error::{Error, RequestKind, Result},
    request::{PaginationConfig, QueryRequest, StageAttachmentConfig},
    response::QueryResponse,
    session::SessionState,
    QueryStats,
};
use crate::{Page, Pages};
use arrow_array::RecordBatch;
use arrow_ipc::reader::StreamReader;
use base64::engine::general_purpose::URL_SAFE;
use base64::Engine;
use bytes::Bytes;
use log::{debug, error, info, warn};
use once_cell::sync::Lazy;
use parking_lot::Mutex;
use percent_encoding::percent_decode_str;
use reqwest::header::{HeaderMap, HeaderValue, ACCEPT, CONTENT_TYPE};
use reqwest::multipart::{Form, Part};
use reqwest::{
    Body, Client as HttpClient, Error as ReqwestError, Request, RequestBuilder, StatusCode,
};
use semver::Version;
use serde::{de, Deserialize};
use serde_json::{json, Value};
use std::collections::{BTreeMap, HashMap};
use std::error::Error as StdError;
use std::io::ErrorKind as IoErrorKind;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::time::sleep;
use tokio_retry::strategy::jitter;
use tokio_stream::StreamExt;
use tokio_util::io::ReaderStream;
use url::Url;

const HEADER_QUERY_ID: &str = "X-DATABEND-QUERY-ID";
const HEADER_QUERY_ATTEMPT: &str = "X-DATABEND-QUERY-ATTEMPT";
const HEADER_TENANT: &str = "X-DATABEND-TENANT";
const HEADER_STICKY_NODE: &str = "X-DATABEND-STICKY-NODE";
const HEADER_WAREHOUSE: &str = "X-DATABEND-WAREHOUSE";
const HEADER_STAGE_NAME: &str = "X-DATABEND-STAGE-NAME";
const HEADER_ROUTE_HINT: &str = "X-DATABEND-ROUTE-HINT";
const TXN_STATE_ACTIVE: &str = "Active";
const HEADER_SQL: &str = "X-DATABEND-SQL";
const HEADER_QUERY_CONTEXT: &str = "X-DATABEND-QUERY-CONTEXT";
const HEADER_SESSION_ID: &str = "X-DATABEND-SESSION-ID";
const CONTENT_TYPE_ARROW: &str = "application/vnd.apache.arrow.stream";
const CONTENT_TYPE_ARROW_OR_JSON: &str = "application/vnd.apache.arrow.stream";
const DEFAULT_USERNAME: &str = "root";

use crate::{mask_secrets, ErrorKind};

mod owned_queries;
mod query_cancel;
#[cfg(test)]
mod query_id_tests;

use owned_queries::{FirstOutcome, OwnedQueries};

static VERSION: Lazy<String> = Lazy::new(|| {
    let version = option_env!("CARGO_PKG_VERSION").unwrap_or("unknown");
    version.to_string()
});

#[derive(Clone)]
pub(crate) struct QueryState {
    pub node_id: String,
    pub last_access_time: Arc<Mutex<Instant>>,
    pub timeout_secs: u64,
}

impl QueryState {
    pub fn need_heartbeat(&self, now: Instant) -> bool {
        let t = *self.last_access_time.lock();
        // Keep subsecond precision so short TTLs leave room for the next scan and the request.
        now.duration_since(t) >= Duration::from_secs(self.timeout_secs) / 2
    }
}

struct HttpResponseData {
    status: StatusCode,
    headers: HeaderMap,
    body: Bytes,
    attempts: u32,
    prior_attempt_maybe_sent: bool,
}

impl HttpResponseData {
    fn is_from_gateway(&self) -> bool {
        self.headers
            .get("x-databend-query-source")
            .is_some_and(|v| v == "gateway")
    }

    fn status_error(&self) -> Error {
        Error::http_status_from(self.status, &self.body, self.is_from_gateway())
    }

    fn can_retry_503(&self, error: &Error) -> bool {
        // The body can identify gateway errors even if a proxy drops the header.
        let gateway = self.is_from_gateway()
            || error
                .server_error()
                .is_some_and(|ec| ec.origin == crate::error_code::ErrorOrigin::Gateway);
        !gateway || error.is_not_forwarded()
    }
}

#[derive(Default)]
struct LastQueryId {
    current: Option<String>,
    // Snapshots exist only for live submission guards. Share the lock with
    // current so invalidating an unsent ID also updates every snapshot.
    pending: HashMap<String, Option<String>>,
}

/// Restore the previous ID only when no attempt could have reached the server.
struct QuerySubmission<'a> {
    client: &'a APIClient,
    query_id: String,
    may_have_reached_server: bool,
}

impl<'a> QuerySubmission<'a> {
    fn new(client: &'a APIClient, query_id: String) -> Self {
        // Own the provisional ID before publishing it to last_query_id().
        client.owned_queries.lock().submission_started(&query_id);
        {
            let mut state = client.last_query_id.lock();
            let previous_id = state.current.replace(query_id.clone());
            state.pending.insert(query_id.clone(), previous_id);
        }
        Self {
            client,
            query_id,
            may_have_reached_server: false,
        }
    }

    fn begin_attempt(&mut self) -> bool {
        // If execute() is dropped before returning, the request may have been sent.
        std::mem::replace(&mut self.may_have_reached_server, true)
    }

    fn attempt_not_sent(&mut self, previous: bool) {
        // A connect failure only rules out this attempt, not earlier ones.
        self.may_have_reached_server = previous;
    }
}

impl Drop for QuerySubmission<'_> {
    fn drop(&mut self) {
        self.rollback_query_id();
        self.client
            .owned_queries
            .lock()
            .submission_ended(&self.query_id, self.may_have_reached_server);
    }
}

impl QuerySubmission<'_> {
    fn rollback_query_id(&self) {
        let mut state = self.client.last_query_id.lock();
        let Some(previous_id) = state.pending.remove(&self.query_id) else {
            return;
        };
        if !self.may_have_reached_server {
            // Otherwise a later rollback could resurrect an unsent query ID.
            for snapshot in state.pending.values_mut() {
                if snapshot.as_ref() == Some(&self.query_id) {
                    *snapshot = previous_id.clone();
                }
            }
            if state.current.as_ref() == Some(&self.query_id) {
                state.current = previous_id;
            }
        }
    }
}

pub struct APIClient {
    pub(crate) session_id: String,
    cli: HttpClient,
    scheme: String,
    host: String,
    port: u16,

    endpoint: Url,

    auth: Arc<dyn Auth>,

    tenant: Option<String>,
    warehouse: Mutex<Option<String>>,
    session_state: Mutex<SessionState>,
    route_hint: RouteHintGenerator,

    disable_login: bool,
    query_result_format: String,
    disable_server_side_params: bool,

    closed: AtomicBool,

    server_version: Option<Version>,

    wait_time_secs: Option<i64>,

    connect_timeout: Duration,
    page_request_timeout: Duration,

    tls_ca_file: Option<String>,
    presign_allow_private: bool,

    presign: Mutex<PresignMode>,
    last_node_id: Mutex<Option<String>>,
    last_query_id: Mutex<LastQueryId>,
    owned_queries: Mutex<OwnedQueries>,

    capability: Capability,

    queries_need_heartbeat: Mutex<HashMap<String, QueryState>>,

    retry_count: u32,
    retry_delay_secs: u64,
}

impl Drop for APIClient {
    fn drop(&mut self) {
        self.close_with_spawn()
    }
}

impl APIClient {
    fn has_transient_io_source(mut source: Option<&(dyn StdError + 'static)>) -> bool {
        while let Some(err) = source {
            if let Some(io_err) = err.downcast_ref::<std::io::Error>() {
                match io_err.kind() {
                    IoErrorKind::TimedOut
                    | IoErrorKind::UnexpectedEof
                    | IoErrorKind::ConnectionReset
                    | IoErrorKind::ConnectionAborted
                    | IoErrorKind::BrokenPipe
                    | IoErrorKind::NotConnected
                    | IoErrorKind::WouldBlock
                    | IoErrorKind::Interrupted => return true,
                    _ => {}
                }
            }
            source = err.source();
        }
        false
    }

    fn retry_reason_for_reqwest(err: &ReqwestError) -> Option<&'static str> {
        if err.is_timeout() {
            Some("request timeout")
        } else if err.is_connect() {
            Some("connection error")
        } else if err.is_request() {
            Some("request error")
        } else if err.is_body() || err.is_decode() {
            if Self::has_transient_io_source(err.source()) {
                Some("response read transient I/O error")
            } else {
                None
            }
        } else {
            None
        }
    }

    fn request_query_id(request: &Request) -> Option<String> {
        request
            .headers()
            .get(HEADER_QUERY_ID)
            .and_then(|v| v.to_str().ok())
            .map(|v| v.to_string())
    }

    fn request_error(error: Error, kind: RequestKind, id: Option<&str>, attempts: u32) -> Error {
        let mut error = error
            .with_request_kind(kind)
            .or_query_id(id)
            .with_attempts(attempts);
        error.map_text(&|text| *text = mask_secrets(text));
        error
    }

    pub async fn new(dsn: &str, name: Option<String>) -> Result<Arc<Self>> {
        let mut client = Self::from_dsn(dsn).await?;
        client.build_client(name).await?;
        if !client.disable_login {
            client.login().await?;
        }
        if client.session_id.is_empty() {
            client.session_id = format!("no_login_{}", uuid::Uuid::new_v4());
        }
        let client = Arc::new(client);
        client.check_presign().await?;
        GLOBAL_CLIENT_MANAGER.register_client(client.clone()).await;
        Ok(client)
    }

    pub fn capability(&self) -> &Capability {
        &self.capability
    }

    /// Whether the REST driver should send bound parameters to the server.
    pub fn server_side_params_enabled(&self) -> bool {
        !self.disable_server_side_params
    }

    fn set_presign_mode(&self, mode: PresignMode) {
        *self.presign.lock() = mode
    }
    fn get_presign_mode(&self) -> PresignMode {
        *self.presign.lock()
    }

    async fn from_dsn(dsn: &str) -> Result<Self> {
        let u = Url::parse(dsn)?;
        let mut client = Self::default();
        if let Some(host) = u.host_str() {
            client.host = host.to_string();
        }

        if !u.username().is_empty() {
            let password = u.password().unwrap_or_default();
            let password = percent_decode_str(password)
                .decode_utf8()
                .map_err(|_| Error::bad_argument("invalid UTF-8 in DSN password".into()))?;
            client.auth = Arc::new(BasicAuth::new(u.username(), password));
        }

        let mut session_state = SessionState::default();

        let database = u.path().trim_start_matches('/');
        if !database.is_empty() {
            session_state.set_database(database);
        }

        let mut scheme = "https";
        for (k, v) in u.query_pairs() {
            match k.as_ref() {
                "wait_time_secs" => {
                    client.wait_time_secs = Some(v.parse()?);
                }
                "max_rows_in_buffer" | "max_rows_per_page" => {
                    return Err(Error::bad_argument(format!(
                        "DSN option {k} has been removed; omit it to use server defaults"
                    )));
                }
                "connect_timeout" => client.connect_timeout = Duration::from_secs(v.parse()?),
                "page_request_timeout_secs" => {
                    client.page_request_timeout = {
                        let secs: u64 = v.parse()?;
                        Duration::from_secs(secs)
                    };
                }
                "presign" => {
                    let presign_mode = match v.as_ref() {
                        "auto" => PresignMode::Auto,
                        "detect" => PresignMode::Detect,
                        "on" => PresignMode::On,
                        "off" => PresignMode::Off,
                        _ => {
                            return Err(Error::bad_argument(format!(
                            "Invalid value for presign: {v}, should be one of auto/detect/on/off"
                        )))
                        }
                    };
                    client.set_presign_mode(presign_mode);
                }
                "tenant" => {
                    client.tenant = Some(v.to_string());
                }
                "warehouse" => {
                    client.warehouse = Mutex::new(Some(v.to_string()));
                }
                "catalog" => {
                    if !v.is_empty() {
                        session_state.set_catalog(v);
                    }
                }
                "role" => session_state.set_role(v),
                "sslmode" => match v.as_ref() {
                    "disable" => scheme = "http",
                    "require" | "enable" => scheme = "https",
                    _ => {
                        return Err(Error::bad_argument(format!(
                            "Invalid value for sslmode: {v}"
                        )))
                    }
                },
                "presign_allow_private" => {
                    client.presign_allow_private = v.parse().map_err(|_| {
                        Error::bad_argument("presign_allow_private must be true or false".into())
                    })?;
                }
                "tls_ca_file" => {
                    client.tls_ca_file = Some(v.to_string());
                }
                "access_token" => {
                    client.auth = Arc::new(AccessTokenAuth::new(v));
                }
                "access_token_file" => {
                    client.auth = Arc::new(AccessTokenFileAuth::new(v));
                }
                "private_key_file" | "private_key_passphrase_file" => {
                    return Err(Error::bad_argument(format!(
                        "DSN option {k} has been removed; use password or access token authentication instead"
                    )));
                }
                "login" => {
                    client.disable_login = match v.as_ref() {
                        "disable" => true,
                        "enable" => false,
                        _ => {
                            return Err(Error::bad_argument(format!(
                                "Invalid value for login: {v}"
                            )))
                        }
                    }
                }
                "server_side_params" => {
                    client.disable_server_side_params = match v.as_ref() {
                        "disable" => true,
                        "enable" => false,
                        _ => {
                            return Err(Error::bad_argument(format!(
                                "Invalid value for server_side_params: {v}"
                            )))
                        }
                    }
                }
                "body_format" => {
                    return Err(Error::bad_argument(
                        "DSN option body_format has been removed; use query_result_format instead"
                            .into(),
                    ));
                }
                "query_result_format" => {
                    let v = v.to_string().to_lowercase();
                    match v.as_str() {
                        "json" | "arrow" => client.query_result_format = v.to_string(),
                        _ => {
                            return Err(Error::bad_argument(format!(
                                "Invalid value for query_result_format: {v}"
                            )))
                        }
                    }
                }
                "retry_count" => {
                    client.retry_count = v.parse()?;
                }
                "retry_delay_secs" => {
                    client.retry_delay_secs = v.parse()?;
                }
                _ => {
                    session_state.set(k, v);
                }
            }
        }
        client.port = match u.port() {
            Some(p) => p,
            None => match scheme {
                "http" => 80,
                "https" => 443,
                _ => unreachable!(),
            },
        };
        client.scheme = scheme.to_string();
        client.endpoint = Url::parse(&format!("{}://{}:{}", scheme, client.host, client.port))?;
        client.session_state = Mutex::new(session_state);

        Ok(client)
    }

    pub fn presign_options(&self) -> PresignOptions {
        PresignOptions {
            tls_ca_file: self.tls_ca_file.clone(),
            allow_private: self.presign_allow_private,
        }
    }

    pub fn host(&self) -> &str {
        self.host.as_str()
    }

    pub fn port(&self) -> u16 {
        self.port
    }

    pub fn scheme(&self) -> &str {
        self.scheme.as_str()
    }

    async fn build_client(&mut self, name: Option<String>) -> Result<()> {
        let ua = match name {
            Some(n) => n,
            None => format!("lake-client-rust/{}", VERSION.as_str()),
        };
        let cookie_provider = GlobalCookieStore::default();
        cookie_provider.add_cookie_str("cookie_enabled=true; Path=/", &self.endpoint);
        let mut cli_builder = HttpClient::builder()
            .user_agent(ua)
            .connect_timeout(self.connect_timeout)
            .cookie_provider(Arc::new(cookie_provider))
            .pool_idle_timeout(Duration::from_secs(1));
        #[cfg(any(feature = "rustls", feature = "native-tls"))]
        if self.scheme == "https" {
            if let Some(ref ca_file) = self.tls_ca_file {
                let cert_pem = tokio::fs::read(ca_file).await?;
                let cert = reqwest::Certificate::from_pem(&cert_pem)?;
                cli_builder = cli_builder.add_root_certificate(cert);
            }
        }
        self.cli = cli_builder.build()?;
        Ok(())
    }

    async fn check_presign(self: &Arc<Self>) -> Result<()> {
        let mode = match self.get_presign_mode() {
            PresignMode::Auto => {
                if self.host.ends_with(".lake.tidbcloud.com")
                    || self.host.ends_with(".lake.tidbcloud.cn")
                    || self.host.ends_with(".tidbcloud.com")
                {
                    PresignMode::On
                } else {
                    PresignMode::Off
                }
            }
            PresignMode::Detect => match self.get_presigned_upload_url("@~/.lakesql/check").await {
                Ok(_) => PresignMode::On,
                Err(e) => {
                    warn!("presign mode off with error detected: {e}");
                    PresignMode::Off
                }
            },
            mode => mode,
        };
        self.set_presign_mode(mode);
        Ok(())
    }

    pub fn current_warehouse(&self) -> Option<String> {
        let guard = self.warehouse.lock();
        guard.clone()
    }

    pub fn current_catalog(&self) -> Option<String> {
        let guard = self.session_state.lock();
        guard.catalog.clone()
    }

    pub fn current_database(&self) -> Option<String> {
        let guard = self.session_state.lock();
        guard.database.clone()
    }

    pub fn set_warehouse(&self, warehouse: impl Into<String>) {
        let mut guard = self.warehouse.lock();
        *guard = Some(warehouse.into());
    }

    pub fn set_database(&self, database: impl Into<String>) {
        let mut guard = self.session_state.lock();
        guard.set_database(database);
    }

    pub fn set_role(&self, role: impl Into<String>) {
        let mut guard = self.session_state.lock();
        guard.set_role(role);
    }

    pub fn set_session(&self, key: impl Into<String>, value: impl Into<String>) {
        let mut guard = self.session_state.lock();
        guard.set(key, value);
    }

    pub async fn current_role(&self) -> Option<String> {
        let guard = self.session_state.lock();
        guard.role.clone()
    }

    fn in_active_transaction(&self) -> bool {
        let guard = self.session_state.lock();
        guard
            .txn_state
            .as_ref()
            .map(|s| s.eq_ignore_ascii_case(TXN_STATE_ACTIVE))
            .unwrap_or(false)
    }

    pub fn username(&self) -> String {
        self.auth.username()
    }

    fn gen_query_id(&self) -> String {
        uuid::Uuid::now_v7().simple().to_string()
    }

    async fn handle_session(&self, session: &Option<SessionState>) {
        let session = match session {
            Some(session) => session,
            None => return,
        };

        // save the updated session state from the server side
        {
            let mut session_state = self.session_state.lock();
            *session_state = session.clone();
        }

        // process warehouse changed via session settings
        if let Some(settings) = session.settings.as_ref() {
            if let Some(v) = settings.get("warehouse") {
                let mut warehouse = self.warehouse.lock();
                *warehouse = Some(v.clone());
            }
        }
    }

    pub fn set_last_node_id(&self, node_id: String) {
        *self.last_node_id.lock() = Some(node_id)
    }

    pub fn set_last_query_id(&self, query_id: Option<String>) {
        self.last_query_id.lock().current = query_id
    }

    /// Return the latest query ID, available before the first response arrives.
    /// The first decoded response's ID takes precedence, even on a SQL error.
    /// A submission proven not to have been sent restores the previous ID.
    pub fn last_query_id(&self) -> Option<String> {
        self.last_query_id.lock().current.clone()
    }

    fn last_node_id(&self) -> Option<String> {
        self.last_node_id.lock().clone()
    }

    fn handle_warnings(&self, resp: &QueryResponse) {
        if let Some(warnings) = &resp.warnings {
            for w in warnings {
                warn!(target: "server_warnings", "server warning: {w}");
            }
        }
    }

    pub async fn start_query(
        self: &Arc<Self>,
        sql: &str,
        need_progress: bool,
        params: Option<serde_json::Value>,
    ) -> Result<Pages> {
        info!("start query");
        self.start_query_inner(sql, None, false, need_progress, params)
            .await
    }

    pub fn finalize_query(self: &Arc<Self>, query_id: &str) {
        let mut mgr = self.queries_need_heartbeat.lock();
        if let Some(state) = mgr.remove(query_id) {
            let self_cloned = self.clone();
            let query_id = query_id.to_owned();
            GLOBAL_RUNTIME.spawn(async move {
                if let Err(e) = self_cloned
                    .end_query(&query_id, false, Some(state.node_id.as_str()))
                    .await
                {
                    error!("failed to final query {query_id}: {e}");
                }
            });
        }
    }

    async fn start_query_inner(
        self: &Arc<Self>,
        sql: &str,
        stage_attachment_config: Option<StageAttachmentConfig<'_>>,
        force_json_body: bool,
        need_progress: bool,
        params: Option<serde_json::Value>,
    ) -> Result<Pages> {
        if !self.in_active_transaction() {
            self.route_hint.next();
        }
        let endpoint = self.endpoint.join("v1/query")?;

        // body
        let session_state = self.session_state();
        let need_sticky = session_state.need_sticky.unwrap_or(false);
        let mut req = QueryRequest::new(sql)
            .with_pagination(
                self.wait_time_secs
                    .map(|wait_time_secs| PaginationConfig { wait_time_secs }),
            )
            .with_session(Some(session_state))
            .with_stage_attachment(stage_attachment_config)
            .with_params(params);

        // headers
        let query_id = self.gen_query_id();
        let mut submission = QuerySubmission::new(self, query_id.clone());
        let accept_arrow = self.accepts_arrow() && !force_json_body;
        let request = (|| {
            let mut headers = self.make_headers(Some(&query_id))?;
            if accept_arrow {
                debug!("accept arrow data");
                headers.insert(ACCEPT, HeaderValue::from_static(CONTENT_TYPE_ARROW_OR_JSON));
                req = req.with_arrow();
            }

            if need_sticky {
                if let Some(node_id) = self.last_node_id() {
                    headers.insert(HEADER_STICKY_NODE, node_id.parse()?);
                }
            }
            let builder = self.cli.post(endpoint).json(&req);
            Ok::<_, Error>(
                self.auth
                    .wrap(builder)?
                    .headers(headers.clone())
                    .timeout(self.page_request_timeout)
                    .build()?,
            )
        })()
        .map_err(|e| Self::request_error(e, RequestKind::QueryStart, Some(&query_id), 0))?;
        let response = self
            .query_request_helper(
                request,
                true,
                RequestKind::QueryStart,
                Some(&mut submission),
            )
            .await?;
        // Without a decoded response, keep ownership under the submitted ID.
        let (resp, batches) = self.handle_page(response, Some(&query_id)).await?;
        Pages::new_with_format(self.clone(), resp, batches, need_progress, accept_arrow)
    }

    fn is_arrow_data(headers: &HeaderMap) -> bool {
        if let Some(typ) = headers.get(CONTENT_TYPE) {
            if let Ok(t) = typ.to_str() {
                return t == CONTENT_TYPE_ARROW;
            }
        }
        false
    }

    async fn handle_page(
        &self,
        response: HttpResponseData,
        submitted_id: Option<&str>,
    ) -> Result<(QueryResponse, Vec<RecordBatch>)> {
        let is_first = submitted_id.is_some();
        let kind = if is_first {
            RequestKind::QueryStart
        } else {
            RequestKind::QueryPage
        };
        let error = |e: Error, id: Option<&str>| {
            let e = if is_first && response.prior_attempt_maybe_sent && e.is_connect_failed() {
                e.with_unknown_outcome("an earlier attempt may have executed the statement")
            } else {
                e
            };
            Self::request_error(e, kind.clone(), id.or(submitted_id), response.attempts)
        };
        if response.status != StatusCode::OK {
            return Err(error(response.status_error(), None));
        }
        let is_arrow_data = Self::is_arrow_data(&response.headers);
        if is_first {
            if let Some(route_hint) = response.headers.get(HEADER_ROUTE_HINT) {
                self.route_hint.set(route_hint.to_str().unwrap_or_default());
            }
        }
        let mut reader = None;
        let resp: QueryResponse = if is_arrow_data {
            if is_first {
                debug!("received arrow data");
            }
            let cursor = std::io::Cursor::new(response.body.as_ref());
            let stream = StreamReader::try_new(cursor, None).map_err(|e| {
                error(
                    Error::protocol(format!("failed to decode arrow stream: {e}")),
                    None,
                )
            })?;
            let schema = stream.schema();
            let Some(header) = schema.metadata.get("response_header") else {
                return Err(error(
                    Error::protocol("missing response_header metadata in arrow payload".into()),
                    None,
                ));
            };
            reader = Some(stream);
            json_from_slice(header.as_bytes()).map_err(|e| error(e, None))?
        } else {
            json_from_slice(&response.body).map_err(|e| error(e, None))?
        };
        if let Some(submitted_id) = submitted_id {
            let outcome = if resp.error.is_none() && resp.next_uri.is_some() {
                FirstOutcome::Running {
                    query_id: &resp.id,
                    node_id: resp.node_id.clone(),
                }
            } else {
                FirstOutcome::Finished
            };
            // Record the server-side ID before publishing it, even if an Arrow
            // batch turns out corrupt or the server returned a SQL error.
            self.owned_queries
                .lock()
                .first_response(submitted_id, outcome);
            self.set_last_query_id(Some(resp.id.clone()));
        }
        let mut batches = vec![];
        if let Some(reader) = reader {
            for batch in reader {
                match batch {
                    Ok(batch) => batches.push(batch),
                    Err(e) => {
                        if is_first {
                            // No Pages will be built, but the query may still run.
                            self.release_owned_query(&resp.id);
                        }
                        return Err(error(
                            Error::protocol(format!("failed to decode arrow batch: {e}")),
                            Some(&resp.id),
                        ));
                    }
                }
            }
        }
        self.handle_session(&resp.session).await;
        if let Some(err) = &resp.error {
            return Err(error(
                Error::new(ErrorKind::QueryFailed(
                    err.clone().with_origin(response.is_from_gateway()),
                )),
                Some(&resp.id),
            ));
        }
        if is_first {
            self.handle_warnings(&resp);
            if let Some(node_id) = &resp.node_id {
                self.set_last_node_id(node_id.clone());
            }
        }
        Ok((resp, batches))
    }

    pub(crate) fn accepts_arrow(&self) -> bool {
        self.query_result_format == "arrow"
    }

    pub async fn query_page(
        &self,
        query_id: &str,
        next_uri: &str,
        node_id: &Option<String>,
    ) -> Result<(QueryResponse, Vec<RecordBatch>)> {
        self.query_page_with_format(query_id, next_uri, node_id, self.accepts_arrow())
            .await
            .map_err(|e| e.or_query_id(Some(query_id)).after_acceptance())
    }

    pub(crate) async fn query_page_with_format(
        &self,
        query_id: &str,
        next_uri: &str,
        node_id: &Option<String>,
        accept_arrow: bool,
    ) -> Result<(QueryResponse, Vec<RecordBatch>)> {
        let response = self
            .send_page_request(query_id, next_uri, node_id, accept_arrow)
            .await?;
        self.handle_page(response, None).await
    }

    async fn send_page_request(
        &self,
        query_id: &str,
        next_uri: &str,
        node_id: &Option<String>,
        accept_arrow: bool,
    ) -> Result<HttpResponseData> {
        let endpoint = self.endpoint.join(next_uri)?;
        if endpoint.origin() != self.endpoint.origin() {
            return Err(Error::bad_argument(
                "query page URL must use the configured endpoint origin".to_string(),
            ));
        }
        info!("query page");
        let mut headers = self.make_headers(Some(query_id))?;
        if accept_arrow {
            headers.insert(ACCEPT, HeaderValue::from_static(CONTENT_TYPE_ARROW_OR_JSON));
        }
        let builder = self.cli.get(endpoint);
        let mut builder = self
            .auth
            .wrap(builder)?
            .headers(headers.clone())
            .timeout(self.page_request_timeout);
        if let Some(node_id) = node_id {
            builder = builder.header(HEADER_STICKY_NODE, node_id)
        }
        let request = builder.build()?;

        self.query_request_helper(request, false, RequestKind::QueryPage, None)
            .await
    }

    pub async fn final_query(&self, query_id: &str, node_id: Option<&str>) -> Result<()> {
        self.end_query(query_id, false, node_id).await
    }

    pub async fn end_query(
        &self,
        query_id: &str,
        is_kill: bool,
        node_id: Option<&str>,
    ) -> Result<()> {
        let (method, request_kind) = if is_kill {
            ("kill", RequestKind::QueryKill)
        } else {
            ("final", RequestKind::QueryFinal)
        };
        let mut endpoint = self.endpoint.join("/v1/query/")?;
        if matches!(query_id, "" | "." | "..") {
            return Err(Error::bad_argument(
                "invalid query ID for the query endpoint".into(),
            ));
        }
        endpoint
            .path_segments_mut()
            .map_err(|()| Error::bad_argument("invalid query endpoint".into()))?
            .pop_if_empty()
            .extend([query_id, method]);
        let headers = self.make_headers(Some(query_id))?;

        info!("{method} query");

        let mut builder = self.cli.post(endpoint).timeout(self.page_request_timeout);
        if let Some(node_id) = node_id {
            builder = builder.header(HEADER_STICKY_NODE, node_id)
        }
        let resp = self
            .send_once(
                self.auth.wrap(builder)?.headers(headers),
                request_kind.clone(),
                query_id,
            )
            .await?;
        if resp.status() != 200 {
            return Err(Self::response_status_error(resp, request_kind, query_id).await);
        }
        Ok(())
    }

    pub async fn query_all(
        self: &Arc<Self>,
        sql: &str,
        params: Option<serde_json::Value>,
    ) -> Result<Page> {
        self.query_all_inner(sql, false, params).await
    }

    pub async fn query_all_inner(
        self: &Arc<Self>,
        sql: &str,
        force_json_body: bool,
        params: Option<serde_json::Value>,
    ) -> Result<Page> {
        let mut pages = self
            .start_query_inner(sql, None, force_json_body, false, params)
            .await?;
        let mut all = Page::default();
        while let Some(page) = pages.next().await {
            all.update(page?);
        }
        Ok(all)
    }

    fn session_state(&self) -> SessionState {
        self.session_state.lock().clone()
    }

    fn make_headers(&self, query_id: Option<&str>) -> Result<HeaderMap> {
        let mut headers = HeaderMap::new();
        if let Some(tenant) = &self.tenant {
            headers.insert(HEADER_TENANT, tenant.parse()?);
        }
        let warehouse = self.warehouse.lock().clone();
        if let Some(warehouse) = warehouse {
            headers.insert(HEADER_WAREHOUSE, warehouse.parse()?);
        }
        let route_hint = self.route_hint.current();
        headers.insert(HEADER_ROUTE_HINT, route_hint.parse()?);
        if let Some(query_id) = query_id {
            headers.insert(HEADER_QUERY_ID, query_id.parse()?);
        }
        Ok(headers)
    }

    pub async fn insert_with_stage(
        self: &Arc<Self>,
        sql: &str,
        stage: &str,
        file_format_options: BTreeMap<&str, &str>,
        copy_options: BTreeMap<&str, &str>,
    ) -> Result<QueryStats> {
        info!("insert with stage");
        let stage_attachment = Some(StageAttachmentConfig {
            location: stage,
            file_format_options: Some(file_format_options),
            copy_options: Some(copy_options),
        });
        let mut pages = self
            .start_query_inner(sql, stage_attachment, true, false, None)
            .await?;
        let mut all = Page::default();
        while let Some(page) = pages.next().await {
            all.update(page?);
        }
        Ok(all.stats)
    }

    async fn get_presigned_upload_url(self: &Arc<Self>, stage: &str) -> Result<PresignedResponse> {
        info!("get presigned upload url: {stage}");
        let sql = format!("PRESIGN UPLOAD {stage}");
        let resp = self.query_all_inner(&sql, true, None).await?;
        if resp.data.len() != 1 {
            return Err(Error::protocol(
                "Empty response from server for presigned request".to_string(),
            ));
        }
        if resp.data[0].len() != 3 {
            return Err(Error::protocol(
                "Invalid response from server for presigned request".to_string(),
            ));
        }
        // resp.data[0]: [ "PUT", "{\"host\":\"s3.us-east-2.amazonaws.com\"}", "https://s3.us-east-2.amazonaws.com/query-storage-xxxxx/tnxxxxx/stage/user/xxxx/xxx?" ]
        let method = resp.data[0][0].clone().unwrap_or_default();
        if method != "PUT" {
            return Err(Error::protocol(format!(
                "Invalid method for presigned upload request: {method}"
            )));
        }
        let headers: BTreeMap<String, String> =
            json_from_slice(resp.data[0][1].as_deref().unwrap_or("{}").as_bytes())?;
        let url = resp.data[0][2].clone().unwrap_or_default();
        Ok(PresignedResponse {
            method,
            headers,
            url,
        })
    }

    pub async fn upload_to_stage(
        self: &Arc<Self>,
        stage: &str,
        data: Reader,
        size: u64,
    ) -> Result<()> {
        match self.get_presign_mode() {
            PresignMode::Off => self.upload_to_stage_with_stream(stage, data, size).await,
            PresignMode::On => {
                let presigned = self.get_presigned_upload_url(stage).await?;
                presign_upload_with_options(presigned, data, size, &self.presign_options()).await
            }
            PresignMode::Auto => {
                unreachable!("PresignMode::Auto should be handled during client initialization")
            }
            PresignMode::Detect => {
                unreachable!("PresignMode::Detect should be handled during client initialization")
            }
        }
    }

    /// Upload data to stage with stream api, should not be used directly, use `upload_to_stage` instead.
    async fn upload_to_stage_with_stream(
        &self,
        stage: &str,
        data: Reader,
        size: u64,
    ) -> Result<()> {
        info!("upload to stage with stream: {stage}, size: {size}");
        let endpoint = self.endpoint.join("v1/upload_to_stage")?;
        let location = StageLocation::try_from(stage)?;
        let query_id = self.gen_query_id();
        let mut headers = self.make_headers(Some(&query_id))?;
        headers.insert(HEADER_STAGE_NAME, location.name.parse()?);
        let stream = Body::wrap_stream(ReaderStream::new(data));
        let part = Part::stream_with_length(stream, size).file_name(location.path);
        let form = Form::new().part("upload", part);
        let builder = self.cli.put(endpoint);
        let resp = self
            .send_once(
                self.auth.wrap(builder)?.headers(headers).multipart(form),
                RequestKind::UploadToStage,
                &query_id,
            )
            .await?;
        if resp.status() != StatusCode::OK {
            return Err(
                Self::response_status_error(resp, RequestKind::UploadToStage, &query_id).await,
            );
        }
        Ok(())
    }

    // use base64 encode whenever possible for safety
    // but also accept raw JSON for test/debug/one-shot operations
    pub fn decode_json_header<T>(key: &str, value: &str) -> Result<T, String>
    where
        T: de::DeserializeOwned,
    {
        if value.starts_with("{") {
            serde_json::from_slice(value.as_bytes())
                .map_err(|e| format!("Invalid value {value} for {key} JSON decode error: {e}",))?
        } else {
            let json = URL_SAFE.decode(value).map_err(|e| {
                format!(
                    "Invalid value {} for {key}, base64 decode error: {}",
                    value, e
                )
            })?;
            serde_json::from_slice(&json).map_err(|e| {
                format!(
                    "Invalid value {value} for {key}, JSON value {},  decode error: {e}",
                    String::from_utf8_lossy(&json)
                )
            })
        }
    }

    pub async fn streaming_load(
        &self,
        sql: &str,
        data: Reader,
        file_name: &str,
    ) -> Result<LoadResponse> {
        let body = Body::wrap_stream(ReaderStream::new(data));
        let part = Part::stream(body).file_name(file_name.to_string());
        let endpoint = self.endpoint.join("v1/streaming_load")?;
        let builder = self.auth.wrap(self.cli.put(endpoint))?;
        let query_id = self.gen_query_id();
        let mut headers = self.make_headers(Some(&query_id))?;
        headers.insert(HEADER_SQL, sql.parse()?);
        let session = serde_json::to_string(&*self.session_state.lock())
            .expect("serialize session state should not fail");
        headers.insert(HEADER_QUERY_CONTEXT, session.parse()?);
        let form = Form::new().part("upload", part);
        let resp = self
            .send_once(
                builder.headers(headers).multipart(form),
                RequestKind::StreamingLoad,
                &query_id,
            )
            .await?;
        let status = resp.status();
        if let Some(value) = resp.headers().get(HEADER_QUERY_CONTEXT) {
            let decoded = value
                .to_str()
                .map_err(|_| "invalid streaming load session header".to_string())
                .and_then(|value| {
                    Self::decode_json_header::<SessionState>(HEADER_QUERY_CONTEXT, value)
                });
            match decoded {
                Ok(session) => *self.session_state.lock() = session,
                Err(e) => {
                    error!("Error decoding session state when streaming load: {e}");
                }
            }
        };
        if status != 200 {
            return Err(
                Self::response_status_error(resp, RequestKind::StreamingLoad, &query_id).await,
            );
        }
        let context = |e| Self::request_error(e, RequestKind::StreamingLoad, Some(&query_id), 1);
        let body = resp
            .bytes()
            .await
            .map_err(|e| context(Error::from_body(e)))?;
        json_from_slice(&body).map_err(context)
    }

    async fn login(&mut self) -> Result<()> {
        let endpoint = self.endpoint.join("/v1/session/login")?;
        let headers = self.make_headers(None)?;
        let body = LoginRequest::from(&*self.session_state.lock());
        // Opt out so the server does not issue session tokens the client will not use.
        let builder = self
            .cli
            .post(endpoint)
            .query(&[("disable_session_token", true)])
            .json(&body);
        let request = self
            .auth
            .wrap(builder)?
            .headers(headers)
            .timeout(self.connect_timeout.saturating_add(Duration::from_secs(10)))
            .build()?;
        let response = self
            .query_request_helper(request, true, RequestKind::Login, None)
            .await?;
        let server_version =
            decode_login_version(response.status, &response.body, response.is_from_gateway())
                .map_err(|e| Self::request_error(e, RequestKind::Login, None, response.attempts))?;
        if let Some(session_id) = response
            .headers
            .get(HEADER_SESSION_ID)
            .and_then(|v| v.to_str().ok())
        {
            self.session_id = session_id.to_string();
        }
        self.capability = Capability::from_server_version(&server_version);
        info!(
            "[session {}] login success, version = {server_version}",
            self.session_id
        );
        self.server_version = Some(server_version);
        Ok(())
    }

    pub(crate) async fn try_heartbeat(&self) -> Result<()> {
        let endpoint = self.endpoint.join("/v1/session/heartbeat")?;
        let queries = self.queries_need_heartbeat.lock().clone();
        let mut node_to_queries = HashMap::<String, Vec<String>>::new();
        let now = Instant::now();

        let mut query_ids = Vec::new();
        for (qid, state) in queries {
            if state.need_heartbeat(now) {
                query_ids.push(qid.to_string());
                if let Some(arr) = node_to_queries.get_mut(&state.node_id) {
                    arr.push(qid);
                } else {
                    node_to_queries.insert(state.node_id, vec![qid]);
                }
            }
        }

        if node_to_queries.is_empty() && !self.session_state.lock().need_sticky.unwrap_or_default()
        {
            return Ok(());
        }

        let body = json!({
           "node_to_queries": node_to_queries
        });
        let headers = self.make_headers(None)?;
        let builder = self.cli.post(endpoint.clone()).json(&body).headers(headers);
        let request = self.auth.wrap(builder)?.build()?;
        let response = self
            .query_request_helper(request, true, RequestKind::Heartbeat, None)
            .await?;
        if response.status != StatusCode::OK {
            return Err(Self::request_error(
                response.status_error(),
                RequestKind::Heartbeat,
                None,
                response.attempts,
            ));
        }
        let json: Value = json_from_slice(&response.body)
            .map_err(|e| Self::request_error(e, RequestKind::Heartbeat, None, response.attempts))?;
        let session_id = self.session_id.as_str();
        info!("[session {session_id}] heartbeat completed");
        if let Some(queries_to_remove) = json.get("queries_to_remove") {
            if let Some(arr) = queries_to_remove.as_array() {
                if !arr.is_empty() {
                    let mut queries = self.queries_need_heartbeat.lock();
                    for q in arr {
                        if let Some(q) = q.as_str() {
                            queries.remove(q);
                        }
                    }
                }
            }
        }
        let now = Instant::now();
        let mut queries = self.queries_need_heartbeat.lock();
        for qid in query_ids {
            if let Some(state) = queries.get_mut(&qid) {
                *state.last_access_time.lock() = now;
            }
        }
        Ok(())
    }

    fn build_log_out_request(&self) -> Result<Request> {
        let endpoint = self.endpoint.join("/v1/session/logout")?;

        let session_state = self.session_state();
        let need_sticky = session_state.need_sticky.unwrap_or(false);
        let mut headers = self.make_headers(None)?;
        if need_sticky {
            if let Some(node_id) = self.last_node_id() {
                headers.insert(HEADER_STICKY_NODE, node_id.parse()?);
            }
        }
        let builder = self.cli.post(endpoint).headers(headers);
        Ok(self.auth.wrap(builder)?.build()?)
    }

    fn need_logout(&self) -> bool {
        self.session_state.lock().need_keep_alive.unwrap_or(false)
    }

    /// Send request with retry and return raw HTTP status/headers/body.
    ///
    /// retry on
    ///   - network/request/body transient errors, subject to the replay policy
    ///   - (optional) 503
    ///   - 401 when the configured authentication can be reloaded
    async fn query_request_helper(
        &self,
        mut request: Request,
        retry_if_503: bool,
        request_kind: RequestKind,
        mut submission: Option<&mut QuerySubmission<'_>>,
    ) -> Result<HttpResponseData> {
        // A detached KILL statement must not be replayed if it could have
        // executed: a second attempt would report the now-killed ID as missing.
        let allow_replay = !matches!(request_kind, RequestKind::QueryKill);
        let query_id = Self::request_query_id(&request);
        let mut maybe_sent = false;
        let mut retries: u32 = 0;
        let max_retries = self.retry_count;
        let retry_delay = Duration::from_secs(self.retry_delay_secs);

        let clone_request = |request: &Request| {
            request
                .try_clone()
                .ok_or_else(|| Error::bad_argument("request not cloneable".to_string()))
        };
        // QueryKill here submits detached KILL SQL, not the /kill endpoint.
        let is_submission = matches!(
            request_kind,
            RequestKind::QueryStart | RequestKind::QueryKill
        );
        let is_page = matches!(request_kind, RequestKind::QueryPage)
            && !request.url().path().ends_with("/final");
        loop {
            if is_submission || is_page {
                // Reuse zero only if no earlier submission could have run.
                // Page and state GETs count every resend of this request.
                let attempt = if is_submission && !maybe_sent {
                    0
                } else {
                    retries
                };
                request
                    .headers_mut()
                    .insert(HEADER_QUERY_ATTEMPT, HeaderValue::from(attempt));
            }
            let req = clone_request(&request).map_err(|e| {
                Self::request_error(e, request_kind.clone(), query_id.as_deref(), retries)
            })?;
            let sent_before = maybe_sent;
            let previously_may_have_reached_server = submission
                .as_deref_mut()
                .map(QuerySubmission::begin_attempt)
                .unwrap_or(false);
            let response = match self.cli.execute(req).await {
                Ok(response) => response,
                Err(err) => {
                    maybe_sent |= !(err.is_connect() || err.is_builder());
                    if err.is_connect() {
                        if let Some(state) = submission.as_mut() {
                            state.attempt_not_sent(previously_may_have_reached_server);
                        }
                    }
                    if let Some(reason) = Self::retry_reason_for_reqwest(&err)
                        .filter(|_| allow_replay || err.is_connect())
                    {
                        if retries >= max_retries.saturating_sub(1) {
                            return Err(Self::request_error(
                                Error::from_send(err, maybe_sent),
                                request_kind,
                                query_id.as_deref(),
                                retries + 1,
                            ));
                        }
                        retries += 1;
                        warn!(
                            "retry {}/{} for {} due to: {} (error: {}), retrying after {} seconds",
                            retries,
                            max_retries,
                            request.url().path(),
                            reason,
                            err.without_url(),
                            retry_delay.as_secs(),
                        );
                        sleep(jitter(retry_delay)).await;
                        continue;
                    }
                    return Err(Self::request_error(
                        Error::from_send(err, maybe_sent),
                        request_kind,
                        query_id.as_deref(),
                        retries + 1,
                    ));
                }
            };

            maybe_sent = true;
            let status = response.status();
            let headers = response.headers().clone();
            let body = match response.bytes().await {
                Ok(body) => body,
                Err(err) => {
                    // Once a response has started, the statement may already have run.
                    if let Some(reason) = Self::retry_reason_for_reqwest(&err).filter(|_| {
                        allow_replay && !matches!(request_kind, RequestKind::QueryStart)
                    }) {
                        if retries >= max_retries.saturating_sub(1) {
                            return Err(Self::request_error(
                                Error::from_body(err),
                                request_kind,
                                query_id.as_deref(),
                                retries + 1,
                            ));
                        }
                        retries += 1;
                        warn!(
                            "retry {}/{} for {} due to: {} (error: {}), retrying after {} seconds",
                            retries,
                            max_retries,
                            request.url().path(),
                            reason,
                            err.without_url(),
                            retry_delay.as_secs(),
                        );
                        sleep(jitter(retry_delay)).await;
                        continue;
                    }
                    return Err(Self::request_error(
                        Error::from_body(err),
                        request_kind,
                        query_id.as_deref(),
                        retries + 1,
                    ));
                }
            };

            let response = HttpResponseData {
                status,
                headers,
                body,
                attempts: retries + 1,
                prior_attempt_maybe_sent: sent_before,
            };
            let error_503 =
                (status == StatusCode::SERVICE_UNAVAILABLE).then(|| response.status_error());
            // A rejection before execution rules out only the current attempt.
            // Keep any uncertainty from an earlier attempt, including a plain 503.
            if status == StatusCode::UNAUTHORIZED
                || error_503.as_ref().is_some_and(Error::is_not_forwarded)
            {
                maybe_sent = sent_before;
                if let Some(state) = submission.as_mut() {
                    state.attempt_not_sent(previously_may_have_reached_server);
                }
            }
            if retry_if_503
                && allow_replay
                && retries < max_retries.saturating_sub(1)
                && error_503
                    .as_ref()
                    .is_some_and(|e| response.can_retry_503(e))
            {
                retries += 1;
                warn!(
                    "retry {}/{} for {} due to: service unavailable (503), server may be starting, retrying after {} seconds",
                    retries,
                    max_retries,
                    request.url().path(),
                    retry_delay.as_secs()
                );
                sleep(jitter(retry_delay)).await;
                continue;
            }

            if status == StatusCode::UNAUTHORIZED
                && self.auth.can_reload()
                && retries < max_retries.saturating_sub(1)
            {
                retries += 1;
                request.headers_mut().remove(reqwest::header::AUTHORIZATION);
                let builder = RequestBuilder::from_parts(self.cli.clone(), request);
                request = self
                    .auth
                    .wrap(builder)
                    .and_then(|builder| builder.build().map_err(Error::from_build))
                    .map_err(|e| {
                        Self::request_error(e, request_kind.clone(), query_id.as_deref(), retries)
                    })?;
                warn!(
                    "retry {}/{} for {} due to: authentication token reloaded, retrying after {} seconds",
                    retries,
                    max_retries,
                    request.url().path(),
                    retry_delay.as_secs()
                );
                sleep(jitter(retry_delay)).await;
                continue;
            }

            return Ok(response);
        }
    }

    async fn send_once(
        &self,
        builder: RequestBuilder,
        kind: RequestKind,
        id: &str,
    ) -> Result<reqwest::Response> {
        let request = builder
            .build()
            .map_err(|e| Self::request_error(Error::from_build(e), kind.clone(), Some(id), 0))?;
        self.cli
            .execute(request)
            .await
            .map_err(|e| Self::request_error(Error::from_send(e, false), kind, Some(id), 1))
    }

    async fn response_status_error(
        response: reqwest::Response,
        kind: RequestKind,
        id: &str,
    ) -> Error {
        let status = response.status();
        let gateway = response
            .headers()
            .get("x-databend-query-source")
            .is_some_and(|v| v == "gateway");
        let error = match response.bytes().await {
            Ok(body) => Error::http_status_from(status, &body, gateway),
            Err(e) => Error::from_body(e),
        };
        Self::request_error(error, kind, Some(id), 1)
    }

    pub async fn logout(http_client: HttpClient, request: Request, session_id: &str) {
        if let Err(err) = http_client.execute(request).await {
            error!(
                "[session {session_id}] logout request failed: {}",
                err.without_url()
            );
        } else {
            info!("[session {session_id}] logout success");
        };
    }

    pub async fn close(&self) {
        let session_id = &self.session_id;
        info!("[session {session_id}] try closing now");
        if self
            .closed
            .compare_exchange(false, true, Ordering::Relaxed, Ordering::Relaxed)
            .is_ok()
        {
            GLOBAL_CLIENT_MANAGER.unregister_client(&self.session_id);
            if self.need_logout() {
                let cli = self.cli.clone();
                let req = match self.build_log_out_request() {
                    Ok(req) => req,
                    Err(e) => {
                        warn!("[session {session_id}] skip logout, cannot build request: {e}");
                        return;
                    }
                };
                Self::logout(cli, req, session_id).await;
            }
        }
    }
    pub fn close_with_spawn(&self) {
        let session_id = &self.session_id;
        info!("[session {session_id}]: try closing with spawn");
        if self
            .closed
            .compare_exchange(false, true, Ordering::Relaxed, Ordering::Relaxed)
            .is_ok()
        {
            GLOBAL_CLIENT_MANAGER.unregister_client(&self.session_id);
            if self.need_logout() {
                let cli = self.cli.clone();
                let req = match self.build_log_out_request() {
                    Ok(req) => req,
                    Err(e) => {
                        warn!("[session {session_id}] skip logout, cannot build request: {e}");
                        return;
                    }
                };
                let session_id = self.session_id.clone();
                GLOBAL_RUNTIME.spawn(async move {
                    Self::logout(cli, req, session_id.as_str()).await;
                });
            }
        }
    }

    pub(crate) fn register_query_for_heartbeat(&self, query_id: &str, state: QueryState) {
        let mut queries = self.queries_need_heartbeat.lock();
        queries.insert(query_id.to_string(), state);
    }

    pub(crate) fn unregister_query_for_heartbeat(&self, query_id: &str) {
        self.queries_need_heartbeat.lock().remove(query_id);
    }

    pub(crate) fn forget_owned_query(&self, query_id: &str) {
        self.owned_queries.lock().finished(query_id);
    }

    pub(crate) fn release_owned_query(&self, query_id: &str) {
        self.owned_queries.lock().result_released(query_id);
    }
}

#[cfg(test)]
mod tracking_tests;

fn json_from_slice<'a, T>(body: &'a [u8]) -> Result<T>
where
    T: Deserialize<'a>,
{
    serde_json::from_slice::<T>(body).map_err(|e| {
        Error::protocol(format!(
            "invalid JSON response ({:?}, line {}, column {})",
            e.classify(),
            e.line(),
            e.column()
        ))
    })
}

impl Default for APIClient {
    fn default() -> Self {
        Self {
            session_id: Default::default(),
            cli: HttpClient::new(),
            scheme: "http".to_string(),
            endpoint: Url::parse("http://localhost:8080").unwrap(),
            host: "localhost".to_string(),
            port: 8000,
            tenant: None,
            warehouse: Mutex::new(None),
            auth: Arc::new(BasicAuth::new(DEFAULT_USERNAME, "")) as Arc<dyn Auth>,
            session_state: Mutex::new(SessionState::default()),
            wait_time_secs: None,
            connect_timeout: Duration::from_secs(10),
            page_request_timeout: Duration::from_secs(300),
            tls_ca_file: None,
            presign_allow_private: false,
            presign: Mutex::new(PresignMode::Auto),
            route_hint: RouteHintGenerator::new(),
            last_node_id: Default::default(),
            disable_server_side_params: false,
            disable_login: false,
            query_result_format: "json".to_string(),
            closed: AtomicBool::new(false),
            last_query_id: Default::default(),
            owned_queries: Default::default(),
            server_version: None,
            capability: Capability::default(),
            queries_need_heartbeat: Default::default(),
            retry_count: 3,
            retry_delay_secs: 10,
        }
    }
}

struct RouteHintGenerator {
    nonce: AtomicU64,
    current: std::sync::Mutex<String>,
}

impl RouteHintGenerator {
    fn new() -> Self {
        let gen = Self {
            nonce: AtomicU64::new(0),
            current: std::sync::Mutex::new("".to_string()),
        };
        gen.next();
        gen
    }

    fn current(&self) -> String {
        let guard = self.current.lock().unwrap();
        guard.clone()
    }

    fn set(&self, hint: &str) {
        let mut guard = self.current.lock().unwrap();
        *guard = hint.to_string();
    }

    fn next(&self) -> String {
        let nonce = self.nonce.fetch_add(1, Ordering::AcqRel);
        let uuid = uuid::Uuid::new_v4();
        let current = format!("rh:{uuid}:{nonce:06}");
        let mut guard = self.current.lock().unwrap();
        guard.clone_from(&current);
        current
    }
}

#[cfg(test)]
mod test {
    use super::*;

    #[tokio::test]
    async fn parse_dsn() -> Result<()> {
        let dsn = "lake://username:password@app.lake.tidbcloud.com/test?wait_time_secs=10&query_result_format=ArRoW&warehouse=wh&sslmode=disable";
        let client = APIClient::from_dsn(dsn).await?;
        assert_eq!(client.host, "app.lake.tidbcloud.com");
        assert_eq!(
            client.endpoint,
            Url::parse("http://app.lake.tidbcloud.com:80")?
        );
        assert_eq!(client.wait_time_secs, Some(10));
        assert_eq!(client.query_result_format, "arrow");
        assert_eq!(client.tenant, None);
        assert_eq!(
            *client.warehouse.try_lock().unwrap(),
            Some("wh".to_string())
        );
        Ok(())
    }

    #[tokio::test]
    async fn parse_dsn_with_catalog() -> Result<()> {
        for (options, expected) in [
            ("", None),
            ("?catalog=", None),
            ("?catalog=iceberg", Some("iceberg")),
        ] {
            let client = APIClient::from_dsn(&format!("lake://localhost/db1{options}")).await?;
            assert_eq!(client.current_catalog().as_deref(), expected);
            assert_eq!(client.current_database().as_deref(), Some("db1"));
            assert!(client.session_state().settings.is_none());
        }
        Ok(())
    }

    #[tokio::test]
    async fn parse_dsn_with_server_side_params() -> Result<()> {
        for (options, enabled) in [
            ("", true),
            ("?server_side_params=enable", true),
            ("?server_side_params=disable", false),
        ] {
            let client = APIClient::from_dsn(&format!("lake://localhost/db1{options}")).await?;
            assert_eq!(client.server_side_params_enabled(), enabled);
            assert!(client.session_state().settings.is_none());
        }
        let result = APIClient::from_dsn("lake://localhost/db1?server_side_params=off").await;
        assert!(
            matches!(result, Err(e) if e.sql_state() == "22023" && e.to_string().contains("server_side_params"))
        );
        Ok(())
    }

    #[tokio::test]
    async fn parse_dsn_rejects_removed_options() {
        for (option, value, hint) in [
            ("max_rows_in_buffer", "5000000", "use server defaults"),
            ("max_rows_per_page", "10000", "use server defaults"),
            ("body_format", "arrow", "use query_result_format instead"),
            (
                "private_key_file",
                "key.pem",
                "use password or access token authentication instead",
            ),
            (
                "private_key_passphrase_file",
                "passphrase.txt",
                "use password or access token authentication instead",
            ),
        ] {
            let dsn = format!("lake://localhost/?{option}={value}");
            let result = APIClient::from_dsn(&dsn).await;
            assert!(
                matches!(result, Err(e) if e.sql_state() == "22023" && e.to_string().contains(option) && e.to_string().contains(hint)),
                "expected a DSN error with migration guidance for {option}"
            );
        }
    }

    #[tokio::test]
    async fn parse_encoded_password() -> Result<()> {
        let dsn = "lake://username:3a%40SC(nYE1k%3D%7B%7BR@localhost";
        let client = APIClient::from_dsn(dsn).await?;
        assert_eq!(client.host(), "localhost");
        assert_eq!(client.port(), 443);
        Ok(())
    }

    #[tokio::test]
    async fn parse_special_chars_password() -> Result<()> {
        let dsn = "lake://username:3a@SC(nYE1k={{R@localhost:8000";
        let client = APIClient::from_dsn(dsn).await?;
        assert_eq!(client.host(), "localhost");
        assert_eq!(client.port(), 8000);
        Ok(())
    }
}
