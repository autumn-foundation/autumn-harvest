//! An in-process MCP server for the client tests (issue #3055).
//!
//! [`FakeServer`] implements [`ImportTransport`] with no network. It pages
//! its tool list, records each request, and plays a scripted answer for
//! each call. A test changes its tools with [`FakeServer::set_tools`], which
//! also delivers `notifications/tools/list_changed`, as a real transport
//! does when the server sends it.

use std::collections::VecDeque;
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;

use autumn_harvest::remote_task::RemoteFuture;
use serde_json::{Value, json};

use super::client::{ImportTransport, LIST_CHANGED, ListChanges, TransportFault};
use crate::authorization::{AuthorizationRequest, Principal};

/// How the fake answers one request.
#[derive(Debug, Clone)]
pub enum Answer {
    /// The JSON-RPC `result`.
    Result(Value),
    /// A transport fault.
    Fault(TransportFault),
    /// Wait for this long, then give the inner answer.
    After(Duration, Box<Self>),
    /// Never answer.
    Hang,
}

/// One request that the fake received.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Received {
    /// The server name that the client sent.
    pub server: String,
    /// The JSON-RPC method.
    pub method: String,
    /// The JSON-RPC params.
    pub params: Value,
}

#[derive(Debug, Default)]
struct State {
    tools: Vec<Value>,
    received: Vec<Received>,
    /// Scripted answers of `tools/call`, in order. An empty queue echoes
    /// the arguments as a success.
    calls: VecDeque<Answer>,
    /// Scripted answers of `tools/list`, in order. An empty queue pages
    /// `tools`.
    lists: VecDeque<Answer>,
    /// A change of the tools that the fake applies after it serves this
    /// many list pages. It models a notification during a listing.
    change_after_pages: Option<(usize, Vec<Value>)>,
    pages_served: usize,
    /// The request that the pre-send check returns, if any.
    authorization: Option<AuthorizationRequest>,
    /// The principal of each pre-send check.
    checked_principals: Vec<Option<Principal>>,
}

/// The fake server. Clone it to keep a handle after the client takes it.
#[derive(Debug, Clone)]
pub struct FakeServer {
    state: Arc<Mutex<State>>,
    page_size: usize,
    changes: ListChanges,
}

impl FakeServer {
    /// A server that lists `tools`, `page_size` at a time.
    pub fn new(tools: Vec<Value>, page_size: usize) -> Self {
        Self {
            state: Arc::new(Mutex::new(State {
                tools,
                ..State::default()
            })),
            page_size,
            changes: ListChanges::new(),
        }
    }

    fn state(&self) -> std::sync::MutexGuard<'_, State> {
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// The handle that the fake marks when its tools change.
    pub fn list_changes(&self) -> ListChanges {
        self.changes.clone()
    }

    /// Replace the tools and send `notifications/tools/list_changed`.
    pub fn set_tools(&self, tools: Vec<Value>) {
        self.state().tools = tools;
        self.notify();
    }

    /// Replace the tools with no notification. It models a change while no
    /// session of the client listens, as across a restart.
    pub fn replace_tools(&self, tools: Vec<Value>) {
        self.state().tools = tools;
    }

    /// Deliver `notifications/tools/list_changed` to the client.
    pub fn notify(&self) {
        let notification = json!({"jsonrpc": "2.0", "method": LIST_CHANGED});
        assert!(self.changes.observe(&notification));
    }

    /// Replace the tools after `pages` more list pages, with a
    /// notification.
    pub fn change_after_pages(&self, pages: usize, tools: Vec<Value>) {
        self.state().change_after_pages = Some((pages, tools));
    }

    /// Make the pre-send check ask for `request`, or ask for nothing.
    pub fn require_authorization(&self, request: Option<AuthorizationRequest>) {
        self.state().authorization = request;
    }

    /// The principal of each pre-send check so far.
    pub fn checked_principals(&self) -> Vec<Option<Principal>> {
        self.state().checked_principals.clone()
    }

    /// Queue the answer of the next `tools/call`.
    pub fn answer_call(&self, answer: Answer) {
        self.state().calls.push_back(answer);
    }

    /// Queue the answer of the next `tools/list`.
    pub fn answer_list(&self, answer: Answer) {
        self.state().lists.push_back(answer);
    }

    /// Each request so far.
    pub fn received(&self) -> Vec<Received> {
        self.state().received.clone()
    }

    /// The requests of `method` so far.
    pub fn received_of(&self, method: &str) -> Vec<Received> {
        let mut out = Vec::new();
        for received in self.received() {
            if received.method == method {
                out.push(received);
            }
        }
        out
    }

    fn record(&self, server: &str, method: &str, params: &Value) {
        self.state().received.push(Received {
            server: server.to_owned(),
            method: method.to_owned(),
            params: params.clone(),
        });
    }

    /// One page of the tools, from the cursor in `params`.
    fn page(&self, params: &Value) -> Answer {
        let mut state = self.state();
        if let Some(answer) = state.lists.pop_front() {
            return answer;
        }
        let start = params
            .get("cursor")
            .and_then(Value::as_str)
            .and_then(|cursor| cursor.strip_prefix("page-"))
            .and_then(|at| at.parse::<usize>().ok())
            .unwrap_or(0);
        let end = start.saturating_add(self.page_size).min(state.tools.len());
        let tools = state.tools.get(start..end).unwrap_or_default().to_vec();
        let mut result = json!({ "tools": tools });
        if end < state.tools.len() {
            result["nextCursor"] = json!(format!("page-{end}"));
        }
        state.pages_served += 1;
        let due = state
            .change_after_pages
            .as_ref()
            .is_some_and(|(pages, _)| *pages == state.pages_served);
        if due && let Some((_, tools)) = state.change_after_pages.take() {
            state.tools = tools;
            drop(state);
            self.notify();
        }
        Answer::Result(result)
    }

    fn call(&self, params: &Value) -> Answer {
        self.state().calls.pop_front().unwrap_or_else(|| {
            let arguments = params.get("arguments").cloned().unwrap_or(Value::Null);
            Answer::Result(json!({
                "content": [{"type": "text", "text": "ok"}],
                "structuredContent": arguments,
            }))
        })
    }
}

/// Play `answer`.
fn play(answer: Answer) -> RemoteFuture<'static, Result<Value, TransportFault>> {
    Box::pin(async move {
        let mut answer = answer;
        loop {
            match answer {
                Answer::Result(result) => return Ok(result),
                Answer::Fault(fault) => return Err(fault),
                Answer::After(wait, inner) => {
                    tokio::time::sleep(wait).await;
                    answer = *inner;
                }
                Answer::Hang => std::future::pending::<()>().await,
            }
        }
    })
}

impl ImportTransport for FakeServer {
    fn tools_list<'a>(
        &'a self,
        server: &'a str,
        params: Value,
    ) -> RemoteFuture<'a, Result<Value, TransportFault>> {
        self.record(server, "tools/list", &params);
        play(self.page(&params))
    }

    fn tools_call<'a>(
        &'a self,
        server: &'a str,
        params: Value,
    ) -> RemoteFuture<'a, Result<Value, TransportFault>> {
        self.record(server, "tools/call", &params);
        play(self.call(&params))
    }

    fn authorization<'a>(
        &'a self,
        _server: &'a str,
        principal: Option<&'a Principal>,
    ) -> RemoteFuture<'a, Option<AuthorizationRequest>> {
        let mut state = self.state();
        state.checked_principals.push(principal.cloned());
        let request = state.authorization.clone();
        drop(state);
        Box::pin(std::future::ready(request))
    }
}
