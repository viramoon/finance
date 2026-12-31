//! Upgrade only the legacy width constraint, and only if a future is enabled.
//! Never alter row bytes, cursors or the namespace of published partitions.
use super::Config;
use anyhow::{Result, ensure};
use finance_ib::market::future_spec;
use rusqlite::Connection;

const SCHEMA: &str = include_str!("../../../../../sql/market-minutes.sql");

pub(super) fn prepare(db: &mut Connection, cfg: &Config) -> Result<()> {
    let tx = db.transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)?;
    tx.execute_batch(SCHEMA)?;
    let futures = super::super::managed::path().is_some()
        || cfg
            .ib
            .as_ref()
            .and_then(|ib| ib.full_market.as_ref())
            .is_some_and(|scope| scope.references.keys().any(|s| future_spec(s).is_some()));
    let definition: String = tx.query_row(
        "SELECT sql FROM sqlite_schema WHERE type='table' AND name='jobs'",
        [],
        |r| r.get(0),
    )?;
    if futures && definition.contains("expected BETWEEN 1 AND 390") {
        // SQLite cannot change a CHECK in place. Recreate only the known
        // checkpoint hooks from trusted literals, never execute stored SQL.
        let hooks: i64 = tx.query_row(
            "SELECT count(*) FROM sqlite_schema WHERE type='trigger' AND tbl_name='jobs'",
            [],
            |r| r.get(0),
        )?;
        let known: i64 = tx.query_row("SELECT count(*) FROM sqlite_schema WHERE type='trigger' AND tbl_name='jobs' AND name IN ('coverage_jobs_INSERT','coverage_jobs_UPDATE')", [], |r| r.get(0))?;
        ensure!(
            hooks == known && matches!(hooks, 0 | 2),
            "unsupported minute hooks"
        );
        tx.execute_batch("ALTER TABLE jobs RENAME TO jobs_cash_v1;")?;
        tx.execute_batch(SCHEMA)?;
        tx.execute_batch("INSERT INTO jobs SELECT * FROM jobs_cash_v1; DROP TABLE jobs_cash_v1;")?;
        // The original indexes existed on jobs_cash_v1 during the first pass.
        tx.execute_batch(SCHEMA)?;
        if hooks == 2 {
            for op in ["INSERT", "UPDATE"] {
                tx.execute_batch(&format!(
                    "CREATE TRIGGER coverage_jobs_{op} AFTER {op} ON jobs
                     WHEN NEW.source='ibkr' AND (NEW.tries>0 OR NEW.state!='waiting' OR NEW.bars IS NOT NULL OR NEW.archive IS NOT NULL)
                     BEGIN INSERT INTO coverage_pending(day,symbol) VALUES(NEW.day,NEW.symbol)
                     ON CONFLICT(day,symbol) DO UPDATE SET revision=revision+1,captured_ns=NULL; END;"
                ))?;
            }
        }
    }
    tx.execute_batch(
        "CREATE INDEX IF NOT EXISTS reference_due ON jobs(due_ms,day,symbol)
            WHERE asset IN ('index','future') AND source='ibkr' AND due_ms IS NOT NULL;
        CREATE TABLE IF NOT EXISTS reference_mode(id INTEGER PRIMARY KEY CHECK(id=1));",
    )?;
    tx.commit()?;
    Ok(())
}
