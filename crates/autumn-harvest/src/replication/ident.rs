//! SQL identifier quoting for the promotion sequence fix.

/// Quote a Postgres identifier for inline interpolation.
///
/// `setval` takes its target as a `regclass` *name*, and a table name cannot be
/// a bind parameter, so [`advance_sequences_after_promotion`](super::advance_sequences_after_promotion) has to build SQL
/// by concatenation. Quoting is therefore the security boundary and it must be
/// **complete**, not a best-effort screen.
///
/// An earlier revision screened instead: it accepted only `[a-z_][a-z0-9_]*`
/// and silently skipped everything else. That was wrong in both directions.
/// An embedder on a `PascalCase` ORM schema had *every* sequence skipped while
/// the command reported success. An ordinary table named `user` or `order`
/// passed the screen, then failed as a bare keyword in the generated SQL.
/// Doubling embedded quotes inside `"…"` is the complete escape for a Postgres
/// identifier. So nothing is left to screen for or to skip.
///
/// This is *not* the whole defence. The catalog query that feeds it also
/// restricts the owning relation to `relkind IN ('r','p')`. A sequence can be
/// `OWNED BY` a **view** column. `FROM <view>` would execute the query of that
/// view, volatile functions included, on the high-privilege DR connection of
/// the operator. Quoting cannot address that. The relation-kind filter does.
#[cfg(feature = "db")]
#[must_use]
pub(super) fn quote_ident(name: &str) -> String {
    let mut out = String::with_capacity(name.len() + 2);
    out.push('"');
    for c in name.chars() {
        if c == '"' {
            out.push('"');
        }
        out.push(c);
    }
    out.push('"');
    out
}

/// Schema-qualify a quoted identifier.
///
/// Qualification is load-bearing, not tidiness. Relation lookups search
/// `pg_temp` *ahead of* the resolved `search_path`, while `current_schema()`
/// still reports `public`. So an unqualified `FROM t` can silently resolve to a
/// session-local temp table. It then sets a sequence from the wrong data, with
/// no error. That is exactly the duplicate-key outage that
/// `advance_sequences_after_promotion` exists to prevent. A qualified name is
/// immune.
#[cfg(feature = "db")]
#[must_use]
pub(super) fn qualified(schema: &str, name: &str) -> String {
    format!("{}.{}", quote_ident(schema), quote_ident(name))
}
