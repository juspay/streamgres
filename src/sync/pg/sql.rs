//! Rendering the query model as Postgres SQL: a [`SingleTableReadQuery`]
//! becomes one `SELECT` whose columns are cast to the types the catalog
//! declares (so every result decodes the same way), whose `WHERE` is the
//! filter tree rendered so that it selects exactly the rows the engine's
//! two-valued evaluation would (the tree has no `NOT`, so a comparison
//! touching `NULL`, unknown to SQL, excludes the row under `AND` and `OR`
//! just as the engine's `false` does; an empty `IN` list is false, a
//! `NOT IN` with a `NULL` member is never true), and every leaf is left
//! as the bare comparison PostgreSQL can serve from an index: wrapping a
//! leaf in `IS TRUE` turns an index condition into a filter over a whole
//! scan. `ORDER BY` / `LIMIT` are emitted only for a finite limit. A
//! count ([`count_sql`]) takes a whole tree: each node gets an alias its
//! columns are qualified with, and an `EXISTS` leaf naming an inner edge
//! becomes `EXISTS (SELECT 1 FROM sub WHERE sub.col = node.col AND …)`,
//! the sub's filter rendered the same way, so the count is the join
//! result at the node — what the node holds when its subs drive it.

use std::cell::Cell;
use std::fmt::Write;

use crate::model::{
    Catalog, ComparisonOperator, Condition, DbTable, MultiTableReadQuery, Order,
    SingleTableReadQuery, Value, ValueType, Where,
};

/// The `SELECT` for `query` over `table`'s declared columns, in the
/// column order [`select_columns`] returns.
pub fn select_sql(query: &SingleTableReadQuery, table: &DbTable) -> String {
    let mut sql = String::from("SELECT ");
    let columns = select_columns(table);
    for (index, column) in columns.iter().enumerate() {
        if index > 0 {
            sql.push_str(", ");
        }
        let declared = &table.columns[*column].r#type;
        sql.push_str(&select_expr(column.as_str(), declared));
    }
    let _ = write!(
        sql,
        " FROM {} WHERE {}",
        quote_table(query.table.as_str()),
        render_where(&query.filter, &Scope::plain(table))
    );
    if query.limit != u32::MAX {
        let clauses: Vec<String> = query
            .order_by
            .iter()
            .map(|clause| {
                let direction = match clause.direction {
                    Order::ASC => "ASC NULLS LAST",
                    Order::DESC => "DESC NULLS FIRST",
                };
                format!("{} {direction}", quote_ident(clause.column.as_str()))
            })
            .collect();
        let _ = write!(
            sql,
            " ORDER BY {} LIMIT {}",
            clauses.join(", "),
            query.limit
        );
    }
    sql
}

/// `SELECT count(*)` of the rows of `query`'s main table matching its
/// filter, stopping at `cap`: the count runs over `LIMIT cap` rows, so
/// the scan ends as soon as the cap is reached. Every node is aliased
/// (`t0` the main, then one per sub in the order they are reached), an
/// `EXISTS` leaf naming an inner edge is the correlated `EXISTS` on the
/// sub's table under the sub's own filter, rendered the same way all the
/// way down, an inner edge no leaf names is conjoined the same, an
/// `EXISTS` naming no inner edge is false and an outer edge is left out;
/// `ORDER BY` and `LIMIT` play no part. A table the catalog does not
/// describe is the error.
pub fn count_sql(
    query: &MultiTableReadQuery,
    catalog: &Catalog,
    cap: u64,
) -> Result<String, String> {
    if let Some(missing) = query
        .tables()
        .into_iter()
        .find(|table| catalog.table(table.as_str()).is_none())
    {
        return Err(format!("table `{missing}` is not in the catalog"));
    }
    let aliases = Cell::new(0);
    let scope = Scope::counted(query, catalog, &aliases)
        .ok_or_else(|| format!("table `{}` is not in the catalog", query.main_table.table))?;
    Ok(format!(
        "SELECT count(*) FROM (SELECT 1 FROM {} AS {} WHERE {} LIMIT {cap}) AS capped",
        quote_table(query.main_table.table.as_str()),
        scope.alias,
        scope.render_node()
    ))
}

/// `EXPLAIN (FORMAT JSON)` of the rows of `name` (described by `table`)
/// matching `filter`, rendered as a plain `SELECT` renders it (an
/// `EXISTS` leaf is false): PostgreSQL's estimate of the rows, nothing
/// read.
pub fn explain_sql(name: &str, table: &DbTable, filter: &Where) -> String {
    format!(
        "EXPLAIN (FORMAT JSON) SELECT 1 FROM {} WHERE {}",
        quote_table(name),
        render_where(filter, &Scope::plain(table))
    )
}

/// What a filter's columns refer to while it is rendered: the table (for
/// the columns' types) and, in a count, the alias the columns are
/// qualified with, the node whose inner edges an `EXISTS` leaf may name,
/// the catalog describing the subs' tables and the counter the next
/// alias is taken from. A plain `SELECT` has none of those: its columns
/// are bare and an `EXISTS` leaf is false.
struct Scope<'a> {
    table: &'a DbTable,
    alias: String,
    node: Option<&'a MultiTableReadQuery>,
    catalog: Option<&'a Catalog>,
    aliases: Option<&'a Cell<usize>>,
}

impl<'a> Scope<'a> {
    /// The scope of a plain `SELECT` over `table`.
    fn plain(table: &'a DbTable) -> Self {
        Scope {
            table,
            alias: String::new(),
            node: None,
            catalog: None,
            aliases: None,
        }
    }

    /// The scope of `node` in a count: the next alias, taken from
    /// `aliases`; `None` when `catalog` does not describe `node`'s table
    /// (which [`count_sql`] rules out before rendering).
    fn counted(
        node: &'a MultiTableReadQuery,
        catalog: &'a Catalog,
        aliases: &'a Cell<usize>,
    ) -> Option<Self> {
        let table = catalog.table(node.main_table.table.as_str())?;
        let index = aliases.get();
        aliases.set(index + 1);
        Some(Scope {
            table,
            alias: format!("t{index}"),
            node: Some(node),
            catalog: Some(catalog),
            aliases: Some(aliases),
        })
    }

    /// The node's filter rendered in this scope, with the correlated
    /// `EXISTS` of every inner edge no leaf names conjoined to it.
    fn render_node(&self) -> String {
        let Some(node) = self.node else {
            return "FALSE".to_owned();
        };
        let named: Vec<usize> = node
            .main_table
            .filter
            .leaf_conditions()
            .into_iter()
            .filter(|leaf| leaf.comparison_operator == ComparisonOperator::EXISTS)
            .filter_map(|leaf| exists_index(&leaf.value))
            .collect();
        let mut parts = vec![render_where(&node.main_table.filter, self)];
        for (index, join) in node.joins.iter().filter(|join| join.is_inner).enumerate() {
            if !named.contains(&index) {
                parts.push(self.semi_join(join));
            }
        }
        if parts.len() == 1 {
            parts.remove(0)
        } else {
            format!("({})", parts.join(" AND "))
        }
    }

    /// An `EXISTS` leaf in this scope: the correlated `EXISTS` on the
    /// inner edge it names, `FALSE` when it names none or the scope is a
    /// plain `SELECT`.
    fn exists(&self, condition: &Condition) -> String {
        self.node
            .zip(exists_index(&condition.value))
            .and_then(|(node, index)| node.inner_join(index))
            .map_or_else(|| "FALSE".to_owned(), |join| self.semi_join(join))
    }

    /// `EXISTS (SELECT 1 FROM sub AS tN WHERE tN.sub_col = alias.main_col
    /// AND <sub's filter>)` for `join`, the sub rendered in a scope of its
    /// own; a composite key is one `=` per column pair, as PostgreSQL
    /// itself spells a row comparison, and keys of different widths (which
    /// the parser never builds) join nothing.
    fn semi_join(&self, join: &crate::model::Join) -> String {
        let (Some(catalog), Some(aliases)) = (self.catalog, self.aliases) else {
            return "FALSE".to_owned();
        };
        let Some(sub) = Scope::counted(&join.sub, catalog, aliases) else {
            return "FALSE".to_owned();
        };
        if join.sub_table_column.parts().count() != join.main_table_column.parts().count() {
            return "FALSE".to_owned();
        }
        let pairs: Vec<String> = join
            .sub_table_column
            .parts()
            .zip(join.main_table_column.parts())
            .map(|(sub_column, main_column)| {
                format!(
                    "{}.{} = {}.{}",
                    sub.alias,
                    quote_ident(sub_column),
                    self.alias,
                    quote_ident(main_column)
                )
            })
            .collect();
        format!(
            "EXISTS (SELECT 1 FROM {} AS {} WHERE ({} AND {}))",
            quote_table(join.sub.main_table.table.as_str()),
            sub.alias,
            pairs.join(" AND "),
            sub.render_node()
        )
    }

    /// `column` qualified with the scope's alias when it has one.
    fn qualified(&self, column: &str) -> String {
        if self.alias.is_empty() {
            quote_ident(column)
        } else {
            format!("{}.{}", self.alias, quote_ident(column))
        }
    }
}

/// The inner edge an `EXISTS` leaf's operand names, if it names one.
fn exists_index(operand: &Value) -> Option<usize> {
    match operand {
        Value::Int(index) => usize::try_from(*index).ok(),
        _ => None,
    }
}

/// The table's columns in a fixed order: primary-key columns first (in
/// declaration order), then the rest sorted by name.
pub fn select_columns(table: &DbTable) -> Vec<&crate::model::ColumnName> {
    table.row_schema().names().iter().collect()
}

/// The Postgres type every column of a declared type is cast to on the
/// way out, so decoding is uniform whatever the column's own type.
pub fn cast_of(declared: &ValueType) -> &'static str {
    match declared {
        ValueType::Int | ValueType::Timestamp | ValueType::Day | ValueType::Time => "int8",
        ValueType::Float => "float8",
        ValueType::Numeric => "numeric",
        ValueType::String | ValueType::Json => "text",
        ValueType::Bool => "bool",
        ValueType::List(_) | ValueType::Map(_, _) => "text",
    }
}

/// The SQL reading one column in the form the engine keeps it: a time
/// column as Postgres's own integer ([`postgres_time`]), a JSON column as the text of its `jsonb`
/// (the cast is nothing for a `jsonb` column, and gives a `json` column's
/// stored text the one spelling `jsonb` has), an array or map column as
/// JSON text, every other cast to its declared type's Postgres form.
pub fn select_expr(column: &str, declared: &ValueType) -> String {
    let quoted = quote_ident(column);
    match declared {
        ValueType::Timestamp | ValueType::Day | ValueType::Time => postgres_time(&quoted, declared),
        ValueType::Json => format!("{quoted}::jsonb::text"),
        ValueType::List(_) | ValueType::Map(_, _) => format!("to_json({quoted})::text"),
        other => format!("{quoted}::{}", cast_of(other)),
    }
}

/// A time column as the integer Postgres stores: microseconds or days since 2000-01-01, the infinities at the integer's ends, microseconds since midnight for a `time`.
/// A timestamp is subtracted from the epoch first, since `extract(epoch …)` rounds far from it; the untyped `+00` epoch reads as UTC for `timestamptz` and as plain midnight for `timestamp`, so no session setting is involved.
fn postgres_time(expr: &str, declared: &ValueType) -> String {
    let (finite, top, bottom) = match declared {
        ValueType::Time => return format!("(extract(epoch FROM {expr}) * 1000000)::int8"),
        ValueType::Day => (format!("{expr} - DATE '2000-01-01'"), i32::MAX.to_string(), i32::MIN.to_string()),
        _ => (
            {
                let since = format!("({expr} - '2000-01-01 00:00:00+00')");
                format!(
                    "((extract(day FROM {since}) * 24 + extract(hour FROM {since})) * 60 + extract(minute FROM {since})) * 60000000 + extract(microseconds FROM {since})"
                )
            },
            i64::MAX.to_string(),
            i64::MIN.to_string(),
        ),
    };
    format!("(CASE WHEN {expr} = 'infinity' THEN {top} WHEN {expr} = '-infinity' THEN {bottom} ELSE {finite} END)::int8")
}

/// A column as the SQL its conditions compare it by: the bare column
/// (qualified by the scope's alias in a count), so an index on it answers
/// the comparison; a time column's literal is converted instead
/// ([`literal_as`]). A JSON column is compared as `jsonb`, which a `json`
/// column has to be turned into (it has no equality of its own) and a
/// `jsonb` column already is: the cast of a `jsonb` column is the bare
/// column, index and all.
fn column_expr(column: &str, scope: &Scope<'_>) -> String {
    match scope.table.column(column).map(|declared| &declared.r#type) {
        Some(ValueType::Json) => format!("{}::jsonb", scope.qualified(column)),
        _ => scope.qualified(column),
    }
}

/// A literal compared against a column of `declared` type: against a JSON column the text the engine holds is the `jsonb` it names.
fn literal_as(value: &Value, declared: Option<&ValueType>) -> String {
    match (value, declared) {
        (Value::String(text), Some(ValueType::Json)) => format!("{}::jsonb", quote_literal(text)),
        _ => literal(value),
    }
}

/// A double-quoted identifier.
/// A table as SQL names it from its catalog name: a bare name in
/// `public`, `schema.table` outside it ([`super::catalog::table_name`]).
pub fn quote_table(name: &str) -> String {
    match name.split_once('.') {
        Some((schema, table)) => format!("{}.{}", quote_ident(schema), quote_ident(table)),
        None => quote_ident(name),
    }
}

pub fn quote_ident(name: &str) -> String {
    format!("\"{}\"", name.replace('"', "\"\""))
}

/// The filter tree as a boolean expression in `scope`.
fn render_where(filter: &Where, scope: &Scope<'_>) -> String {
    match filter {
        Where::Condition(condition) => render_condition(condition, scope),
        Where::AND(children) if children.is_empty() => "TRUE".to_owned(),
        Where::OR(children) if children.is_empty() => "FALSE".to_owned(),
        Where::AND(children) => {
            let parts: Vec<String> = children
                .iter()
                .map(|child| render_where(child, scope))
                .collect();
            format!("({})", parts.join(" AND "))
        }
        Where::OR(children) => {
            let parts: Vec<String> = children
                .iter()
                .map(|child| render_where(child, scope))
                .collect();
            format!("({})", parts.join(" OR "))
        }
    }
}

/// One leaf, with the engine's `NULL` and list semantics made explicit.
fn render_condition(condition: &Condition, scope: &Scope<'_>) -> String {
    use ComparisonOperator::*;
    if condition.column.is_composite() && condition.comparison_operator != EXISTS {
        return render_composite(condition, scope);
    }
    let column = column_expr(condition.column.as_str(), scope);
    let declared = scope
        .table
        .column(condition.column.as_str())
        .map(|declared| &declared.r#type);
    match condition.comparison_operator {
        IN | NOT_IN => {
            let members = members_of(&condition.value);
            let negated = condition.comparison_operator == NOT_IN;
            if negated && members.iter().any(Value::is_null) {
                return "FALSE".to_owned();
            }
            let literals: Vec<String> = members
                .iter()
                .filter(|value| !value.is_null())
                .map(|value| literal_as(value, declared))
                .collect();
            if literals.is_empty() {
                return if negated { "TRUE" } else { "FALSE" }.to_owned();
            }
            let keyword = if negated { "NOT IN" } else { "IN" };
            format!("{column} {keyword} ({})", literals.join(", "))
        }
        EXISTS => scope.exists(condition),
        IS if condition.value.is_null() => format!("{column} IS NULL"),
        IS_NOT if condition.value.is_null() => format!("{column} IS NOT NULL"),
        _ if condition.value.is_null() => "FALSE".to_owned(),
        IS | IS_NOT => "FALSE".to_owned(),
        EQ => format!("{column} = {}", literal_as(&condition.value, declared)),
        NEQ => format!("{column} <> {}", literal_as(&condition.value, declared)),
        GT => format!("{column} > {}", literal_as(&condition.value, declared)),
        GTE => format!("{column} >= {}", literal_as(&condition.value, declared)),
        LT => format!("{column} < {}", literal_as(&condition.value, declared)),
        LTE => format!("{column} <= {}", literal_as(&condition.value, declared)),
    }
}

/// A leaf on a composite key: the key's columns as a row constructor,
/// compared whole with tuples of the same width, each component typed by
/// its own column (an `unknown` literal in a row constructor takes the
/// column's type, which keeps `uuid` and enum columns comparable; the
/// list stays a row constructor at every length for that reason, where
/// a `VALUES` would type its text columns as `text`). The engine compares
/// a composite by equality and membership only, so any other operator is
/// `FALSE`; a tuple the key could never equal (not a list, the wrong
/// width, a `NULL` component) is left out of an `IN`, makes a `NOT IN`
/// `FALSE` (as a `NULL` member does) and makes an `=` `FALSE`. A key with
/// a `NULL` component has no value in the engine, so `<>` and `NOT IN`,
/// which PostgreSQL would hold true for such a row, require every
/// component present.
fn render_composite(condition: &Condition, scope: &Scope<'_>) -> String {
    use ComparisonOperator::*;
    let parts: Vec<&str> = condition.column.parts().collect();
    let columns: Vec<String> = parts.iter().map(|part| column_expr(part, scope)).collect();
    let row = format!("({})", columns.join(", "));
    let present: Vec<String> = columns
        .iter()
        .map(|column| format!("{column} IS NOT NULL"))
        .collect();
    let present = present.join(" AND ");
    let tuple = |value: &Value| -> Option<String> {
        let Value::List(components) = value else {
            return None;
        };
        if components.len() != parts.len() || components.iter().any(Value::is_null) {
            return None;
        }
        let literals: Vec<String> = components
            .iter()
            .zip(&parts)
            .map(|(component, part)| {
                let declared = scope.table.column(part).map(|declared| &declared.r#type);
                literal_as(component, declared)
            })
            .collect();
        Some(format!("({})", literals.join(", ")))
    };
    match condition.comparison_operator {
        EQ => tuple(&condition.value).map_or_else(
            || "FALSE".to_owned(),
            |literal| format!("{row} = {literal}"),
        ),
        NEQ => tuple(&condition.value).map_or_else(
            || "FALSE".to_owned(),
            |literal| format!("({row} <> {literal} AND {present})"),
        ),
        IN | NOT_IN => {
            let members = members_of(&condition.value);
            let negated = condition.comparison_operator == NOT_IN;
            let tuples: Vec<String> = members.iter().filter_map(tuple).collect();
            if negated && tuples.len() != members.len() {
                return "FALSE".to_owned();
            }
            if tuples.is_empty() {
                return if negated { "TRUE" } else { "FALSE" }.to_owned();
            }
            if negated {
                return format!("({row} NOT IN ({}) AND {present})", tuples.join(", "));
            }
            format!("{row} IN ({})", tuples.join(", "))
        }
        _ => "FALSE".to_owned(),
    }
}

/// The members of an `IN` / `NOT IN` operand: a literal list's items, a
/// shared set's current members, or the lone value itself.
fn members_of(value: &Value) -> Vec<Value> {
    match value {
        Value::List(items) => items.clone(),
        Value::Set(set) => set.members(),
        other => vec![other.clone()],
    }
}

/// A value as a SQL literal.
fn literal(value: &Value) -> String {
    match value {
        Value::Null => "NULL".to_owned(),
        Value::String(text) => quote_literal(text),
        Value::Int(int) => int.to_string(),
        Value::Float(float) if float.is_nan() => "'NaN'::float8".to_owned(),
        Value::Float(float) if float.is_infinite() && *float > 0.0 => {
            "'Infinity'::float8".to_owned()
        }
        Value::Float(float) if float.is_infinite() => "'-Infinity'::float8".to_owned(),
        Value::Float(float) => format!("{float:?}::float8"),
        Value::Bool(true) => "TRUE".to_owned(),
        Value::Bool(false) => "FALSE".to_owned(),
        // Untyped, so each takes its column's type; the `+00` makes a `timestamptz` read it as UTC.
        Value::Timestamp(at) => quote_literal(&super::text::timestamp_literal(*at)),
        Value::Day(day) => quote_literal(&super::text::day_literal(*day)),
        Value::Time(time) => quote_literal(&time.text()),
        Value::Numeric(number) => format!("'{number}'::numeric"),
        Value::List(_) | Value::Map(_) | Value::Set(_) => "NULL".to_owned(),
    }
}

/// A string literal that reads the same whatever the session's `standard_conforming_strings`, so no value can close it early.
pub fn quote_literal(text: &str) -> String {
    let quoted = text.replace('\'', "''");
    if text.contains('\\') {
        // An escape string treats a backslash as an escape under either setting, so each one is doubled.
        format!("E'{}'", quoted.replace('\\', "\\\\"))
    } else {
        format!("'{quoted}'")
    }
}
