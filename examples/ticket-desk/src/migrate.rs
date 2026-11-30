//! Schema changes, one of each kind the engine treats differently.
//!
//! The engine notices a migration at the next write to the changed table, then restarts and loads its kept queries again.

use diesel::QueryResult;
use diesel_async::{AsyncPgConnection, SimpleAsyncConnection};

/// One migration.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Step {
    /// `tags text NOT NULL DEFAULT ''` on tickets: the engine restarts.
    Widen,
    /// The enum `ticket_kind` and `kind ticket_kind` on tickets, filled in: the engine restarts and then knows the type.
    NewType,
    /// Drops both columns and the type: the engine stops.
    Drop,
}

impl Step {
    /// A step by its command-line name.
    pub fn parse(name: &str) -> Option<Step> {
        match name {
            "widen" => Some(Step::Widen),
            "new-type" => Some(Step::NewType),
            "drop" => Some(Step::Drop),
            _ => None,
        }
    }

    /// The SQL the step runs.
    pub fn sql(self) -> &'static str {
        match self {
            Step::Widen => "ALTER TABLE tickets ADD COLUMN IF NOT EXISTS tags text NOT NULL DEFAULT ''",
            Step::NewType => "
                DO $$ BEGIN
                    CREATE TYPE ticket_kind AS ENUM ('bug', 'task', 'question');
                EXCEPTION WHEN duplicate_object OR unique_violation THEN NULL; END $$;
                ALTER TABLE tickets ADD COLUMN IF NOT EXISTS kind ticket_kind;
                UPDATE tickets SET kind = (ARRAY['bug', 'task', 'question'])[1 + id % 3]::ticket_kind
                 WHERE kind IS NULL",
            Step::Drop => "
                ALTER TABLE tickets DROP COLUMN IF EXISTS tags;
                ALTER TABLE tickets DROP COLUMN IF EXISTS kind;
                DROP TYPE IF EXISTS ticket_kind",
        }
    }

    /// What to expect of the engine after the step.
    pub fn expectation(self) -> &'static str {
        match self {
            Step::Widen => {
                "the engine restarts on the next write to tickets and loads its kept queries again; reads go to Postgres meanwhile"
            }
            Step::NewType => {
                "the engine restarts on the next write to tickets, reads the new type and loads its kept queries again; reads go to Postgres meanwhile"
            }
            Step::Drop => {
                "the engine restarts on the next write to tickets and serves the schema as it is; reads go to Postgres meanwhile"
            }
        }
    }

    /// Runs the step, then writes one ticket so the change feed describes the changed table at once.
    pub async fn run(self, conn: &mut AsyncPgConnection) -> QueryResult<()> {
        conn.batch_execute(self.sql()).await?;
        conn.batch_execute("UPDATE tickets SET id = id WHERE id = (SELECT min(id) FROM tickets)")
            .await
    }
}
