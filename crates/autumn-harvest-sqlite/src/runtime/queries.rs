//! Workflow queries.

use autumn_harvest::ExecutionId;
use autumn_harvest::frame::boxed;
use serde_json::Value;

use crate::error::SqliteResult;
use crate::query::QueryReplay;

use super::SqliteRuntime;
use super::checks::capped;

impl SqliteRuntime {
    /// Run the query `name` on `exec` with `args`, and return its answer
    /// (issue #2022).
    ///
    /// The query replays the stored history to the run's frontier, then calls
    /// the handler that `ctx.register_query` registered. It writes nothing:
    /// no event, no row, no staged-signal delivery, no activity body.
    ///
    /// The handler call records `harvest.query.duration` on the recorder of
    /// [`set_metrics`](Self::set_metrics), as the Postgres route does. A name
    /// that no handler serves records nothing.
    ///
    /// - A running run answers with the state at its frontier: the first
    ///   command that the history does not record.
    /// - A terminal run answers with the state at its recorded end.
    ///
    /// The replay runs workflow code up to the frontier, as a drive does.
    /// Code past the last recorded event runs again in each query. That
    /// includes a `ctx.side_effect` closure the history does not record yet.
    ///
    /// The call reads the rows immediately. The returned future then replays
    /// them, so it borrows nothing from the runtime. The answer is a
    /// point-in-time read as of the call.
    ///
    /// ```no_run
    /// # async fn example(
    /// #     rt: &autumn_harvest_sqlite::SqliteRuntime,
    /// #     exec: autumn_harvest_sqlite::ExecutionId,
    /// # ) -> autumn_harvest_sqlite::SqliteResult<()> {
    /// let stage = rt.query(exec, "stage", serde_json::Value::Null).await?;
    /// # Ok(())
    /// # }
    /// ```
    ///
    /// # Errors
    ///
    /// The future resolves to an error in these cases:
    ///
    /// - [`SqliteError::PayloadTooDeep`](crate::SqliteError::PayloadTooDeep): `args` nests past
    ///   [`MAX_PAYLOAD_DEPTH`](crate::MAX_PAYLOAD_DEPTH). This check comes first.
    /// - [`SqliteError::ExecutionNotFound`](crate::SqliteError::ExecutionNotFound): the id is unknown.
    /// - [`SqliteError::UnknownWorkflow`](crate::SqliteError::UnknownWorkflow): the workflow is not registered.
    /// - [`SqliteError::QueryNotFound`](crate::SqliteError::QueryNotFound): the replay registers no handler
    ///   named `name`.
    /// - [`SqliteError::QueryFailed`](crate::SqliteError::QueryFailed): the handler returns `Err`.
    /// - [`SqliteError::QueryPanicked`](crate::SqliteError::QueryPanicked): the handler panics, or the workflow
    ///   panics during the replay of a running run.
    /// - [`SqliteError::QueryTimedOut`](crate::SqliteError::QueryTimedOut): the replay passes the query timeout.
    /// - [`SqliteError::QueryUnavailable`](crate::SqliteError::QueryUnavailable): a terminal run cannot give a
    ///   stable answer.
    /// - [`SqliteError::NonDeterministic`](crate::SqliteError::NonDeterministic): the workflow code changed, so the
    ///   replay of a running run diverges. A drive returns the same error.
    /// - A persistence error: a row cannot be read.
    pub fn query(
        &self,
        exec: ExecutionId,
        name: &str,
        args: Value,
    ) -> impl std::future::Future<Output = SqliteResult<Value>> + Send + 'static {
        let args = capped("query_args", args);
        let loaded = QueryReplay::load(
            &self.conn,
            &self.workflows,
            &self.query_handlers,
            self.history_policy,
            self.shared_state.clone(),
            exec,
        );
        let name = name.to_string();
        let timeout = self.query_timeout;
        // A clone of the recorder, so the future borrows nothing.
        let metrics = std::sync::Arc::clone(&self.metrics);
        async move {
            let args = args?;
            let replay = loaded?;
            // On the heap, the run adds only a pointer to this future. A
            // caller then holds a small future in a debug build.
            boxed(|| replay.run(name, args, timeout, metrics.as_ref())).await
        }
    }

    /// List the query handler names of `exec`, sorted.
    ///
    /// The list replays the run as [`query`](Self::query) does. It holds the
    /// names that the body registers and the declarative `#[query]`
    /// handlers of the workflow, as the Postgres route does.
    ///
    /// # Errors
    ///
    /// The future resolves to the load and replay errors of
    /// [`query`](Self::query).
    pub fn query_names(
        &self,
        exec: ExecutionId,
    ) -> impl std::future::Future<Output = SqliteResult<Vec<String>>> + Send + use<> {
        let loaded = QueryReplay::load(
            &self.conn,
            &self.workflows,
            &self.query_handlers,
            self.history_policy,
            self.shared_state.clone(),
            exec,
        );
        let timeout = self.query_timeout;
        async move {
            let replay = loaded?;
            boxed(|| replay.names(timeout)).await
        }
    }

    /// Set the time limit of a query replay. The default is
    /// [`DEFAULT_QUERY_TIMEOUT`](crate::DEFAULT_QUERY_TIMEOUT), 5 s.
    ///
    /// A future that [`query`](Self::query) already returned keeps the old
    /// limit. A limit too large to add to the current time means no limit.
    pub const fn set_query_timeout(&mut self, timeout: std::time::Duration) {
        self.query_timeout = timeout;
    }

    /// The time limit of a query replay.
    #[must_use]
    pub const fn query_timeout(&self) -> std::time::Duration {
        self.query_timeout
    }

    /// Whether a drive fires due schedules. The SQLite plugin sets it from
    /// `harvest.scheduler_enabled`.
    #[must_use]
    pub const fn schedules_enabled(&self) -> bool {
        self.schedules_enabled
    }

    /// Prove that the runtime can write its Harvest file. The write rolls
    /// back, so the file does not change.
    ///
    /// # Errors
    ///
    /// Returns [`SqliteError::Sqlite`](crate::SqliteError::Sqlite) when the
    /// file refuses the write.
    pub fn probe_write(&self) -> crate::error::SqliteResult<()> {
        crate::admin_reads::probe_write(&self.conn)
    }

    /// The history policy of each drive. A replay outside a drive uses it,
    /// so `ctx.should_continue_as_new()` answers as on the drive.
    #[must_use]
    pub const fn history_policy(&self) -> autumn_harvest::WorkflowHistoryPolicy {
        self.history_policy
    }

    // ── Drivers ──────────────────────────────────────────────────────────────
}
