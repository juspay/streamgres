//! The engine's operation counters, which show that a write's cost follows its relevance rather than the number of subscriptions.

use std::fmt;

/// Cumulative counters of registration, routing, storage reads, window upkeep and emitted operations, diffed to isolate one write's cost.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct IvmStats {
    pub queries_registered: u64,
    pub disjuncts_registered: u64,
    pub conditions_indexed: u64,
    pub snapshots_shared: u64,
    pub conditions_replaced: u64,
    pub writes_processed: u64,
    pub columns_probed: u64,
    pub conditions_evaluated: u64,
    pub index_hits: u64,
    pub disjunct_increments: u64,
    pub disjuncts_fired: u64,
    pub membership_probes: u64,
    pub membership_hits: u64,
    pub queries_impacted: u64,
    pub storage_reads: u64,
    pub window_evictions: u64,
    pub window_refills: u64,
    pub window_rejections: u64,
    pub window_capped: u64,
    pub page_rounds: u64,
    pub page_lookups: u64,
    pub row_reads: u64,
    pub ops_add: u64,
    pub ops_delete: u64,
}

impl IvmStats {
    /// The counters' movement since `earlier`.
    #[cfg(feature = "internals")]
    pub fn diff(&self, earlier: &IvmStats) -> IvmStats {
        IvmStats {
            queries_registered: self.queries_registered - earlier.queries_registered,
            disjuncts_registered: self.disjuncts_registered - earlier.disjuncts_registered,
            conditions_indexed: self.conditions_indexed - earlier.conditions_indexed,
            snapshots_shared: self.snapshots_shared - earlier.snapshots_shared,
            conditions_replaced: self.conditions_replaced - earlier.conditions_replaced,
            writes_processed: self.writes_processed - earlier.writes_processed,
            columns_probed: self.columns_probed - earlier.columns_probed,
            conditions_evaluated: self.conditions_evaluated - earlier.conditions_evaluated,
            index_hits: self.index_hits - earlier.index_hits,
            disjunct_increments: self.disjunct_increments - earlier.disjunct_increments,
            disjuncts_fired: self.disjuncts_fired - earlier.disjuncts_fired,
            membership_probes: self.membership_probes - earlier.membership_probes,
            membership_hits: self.membership_hits - earlier.membership_hits,
            queries_impacted: self.queries_impacted - earlier.queries_impacted,
            storage_reads: self.storage_reads - earlier.storage_reads,
            window_evictions: self.window_evictions - earlier.window_evictions,
            window_refills: self.window_refills - earlier.window_refills,
            window_rejections: self.window_rejections - earlier.window_rejections,
            window_capped: self.window_capped - earlier.window_capped,
            page_rounds: self.page_rounds - earlier.page_rounds,
            page_lookups: self.page_lookups - earlier.page_lookups,
            row_reads: self.row_reads - earlier.row_reads,
            ops_add: self.ops_add - earlier.ops_add,
            ops_delete: self.ops_delete - earlier.ops_delete,
        }
    }

}

impl fmt::Display for IvmStats {
    /// Multi-line, dot-aligned rendering of every counter.
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        writeln!(
            f,
            "queries registered ......... {}",
            self.queries_registered
        )?;
        writeln!(
            f,
            "disjuncts registered ....... {}",
            self.disjuncts_registered
        )?;
        writeln!(
            f,
            "condition links indexed .... {}",
            self.conditions_indexed
        )?;
        writeln!(f, "snapshots shared ........... {}", self.snapshots_shared)?;
        writeln!(
            f,
            "conditions replaced ........ {}",
            self.conditions_replaced
        )?;
        writeln!(f, "writes processed ........... {}", self.writes_processed)?;
        writeln!(f, "columns probed ............. {}", self.columns_probed)?;
        writeln!(
            f,
            "conditions matched ......... {}",
            self.conditions_evaluated
        )?;
        writeln!(f, "condition hits ............. {}", self.index_hits)?;
        writeln!(
            f,
            "disjunct increments ........ {}",
            self.disjunct_increments
        )?;
        writeln!(f, "disjuncts fired ............ {}", self.disjuncts_fired)?;
        writeln!(
            f,
            "membership probes / hits ... {} / {}",
            self.membership_probes, self.membership_hits
        )?;
        writeln!(f, "queries impacted ........... {}", self.queries_impacted)?;
        writeln!(f, "storage reads asked ........ {}", self.storage_reads)?;
        writeln!(
            f,
            "window evictions / refills . {} / {}",
            self.window_evictions, self.window_refills
        )?;
        writeln!(
            f,
            "page rows rejected / capped  {} / {}",
            self.window_rejections, self.window_capped
        )?;
        writeln!(
            f,
            "page rounds / lookups ...... {} / {}",
            self.page_rounds, self.page_lookups
        )?;
        writeln!(f, "rows read again ............ {}", self.row_reads)?;
        write!(
            f,
            "ops emitted ................ {} adds, {} deletes",
            self.ops_add, self.ops_delete
        )
    }
}
