//! Renders the query model as Postgres SQL whose filter selects exactly the rows the engine's two-valued evaluation would, every leaf left index-friendly.

use std::cell::Cell;
use std::fmt::Write;

use crate::model::{
    Catalog, ComparisonOperator, Condition, DbTable, MultiTableReadQuery, Order,
    SingleTableReadQuery, Value, ValueType, Where,
};

/// The `SELECT` for `query` over `table`'s columns, in [`select_columns`] order.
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
        render_where(&query.filter, &Scope::plain())
    );
    if query.limit != u32::MAX {
        let clauses: Vec<String> = query
            .order_by
            .iter()
            .map(|clause| {
                let direction = match clause.direction {
                    Order::Asc => "ASC NULLS LAST",
                    Order::Desc => "DESC NULLS FIRST",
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

/// Counts the rows of `query`'s main table up to `cap`, each node aliased and each inner edge a correlated `EXISTS`.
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

/// `EXPLAIN (FORMAT JSON)` of `name`'s rows matching `filter`, an `EXISTS` leaf rendered false.
pub fn explain_sql(name: &str, filter: &Where) -> String {
    format!(
        "EXPLAIN (FORMAT JSON) SELECT 1 FROM {} WHERE {}",
        quote_table(name),
        render_where(filter, &Scope::plain())
    )
}

/// What a filter's columns refer to while rendered: in a count, the alias, node and catalog an `EXISTS` leaf needs.
struct Scope<'a> {
    alias: String,
    node: Option<&'a MultiTableReadQuery>,
    catalog: Option<&'a Catalog>,
    aliases: Option<&'a Cell<usize>>,
}

impl<'a> Scope<'a> {
    /// The scope of a plain `SELECT`.
    fn plain() -> Self {
        Scope {
            alias: String::new(),
            node: None,
            catalog: None,
            aliases: None,
        }
    }

    /// The scope of `node` in a count under the next alias, `None` when the catalog lacks its table.
    fn counted(
        node: &'a MultiTableReadQuery,
        catalog: &'a Catalog,
        aliases: &'a Cell<usize>,
    ) -> Option<Self> {
        catalog.table(node.main_table.table.as_str())?;
        let index = aliases.get();
        aliases.set(index + 1);
        Some(Scope {
            alias: format!("t{index}"),
            node: Some(node),
            catalog: Some(catalog),
            aliases: Some(aliases),
        })
    }

    /// The node's filter in this scope, with every inner edge no leaf names conjoined.
    fn render_node(&self) -> String {
        let Some(node) = self.node else {
            return "FALSE".to_owned();
        };
        let named: Vec<usize> = node
            .main_table
            .filter
            .leaf_conditions()
            .into_iter()
            .filter(|leaf| leaf.comparison_operator == ComparisonOperator::Exists)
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

    /// An `EXISTS` leaf in this scope, `FALSE` when it names no edge or the scope is a plain `SELECT`.
    fn exists(&self, condition: &Condition) -> String {
        self.node
            .zip(exists_index(&condition.value))
            .and_then(|(node, index)| node.inner_join(index))
            .map_or_else(|| "FALSE".to_owned(), |join| self.semi_join(join))
    }

    /// The correlated `EXISTS` of `join`, a composite key compared one column pair at a time.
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

/// The table's columns, key columns first in declared order and the rest by name.
pub fn select_columns(table: &DbTable) -> Vec<&crate::model::ColumnName> {
    table.row_schema().names().iter().collect()
}

/// The type a declared type is cast to on the way out, so every result decodes alike.
pub fn cast_of(declared: &ValueType) -> &'static str {
    match declared {
        ValueType::Int | ValueType::Timestamp | ValueType::Day | ValueType::Time => "int8",
        ValueType::Float => "float8",
        ValueType::Numeric => "numeric",
        ValueType::String | ValueType::Json => "text",
        ValueType::Bool => "bool",
        ValueType::List(_) => "text",
    }
}

/// The SQL reading one column in the form the engine keeps it: a time column as Postgres's own integer ([`postgres_time`]), a JSON column as Postgres's own text of it (a `json` column as written), an array or map column as JSON text, every other cast to its declared type's Postgres form.
pub fn select_expr(column: &str, declared: &ValueType) -> String {
    let quoted = quote_ident(column);
    match declared {
        ValueType::Timestamp | ValueType::Day | ValueType::Time => postgres_time(&quoted, declared),
        ValueType::List(_) => format!("to_json({quoted})::text"),
        other => format!("{quoted}::{}", cast_of(other)),
    }
}

/// A time column as the integer Postgres stores, computed without depending on any session setting.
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


/// A table's catalog name as a quoted SQL identifier.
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
        Where::And(children) if children.is_empty() => "TRUE".to_owned(),
        Where::Or(children) if children.is_empty() => "FALSE".to_owned(),
        Where::And(children) => {
            let parts: Vec<String> = children
                .iter()
                .map(|child| render_where(child, scope))
                .collect();
            format!("({})", parts.join(" AND "))
        }
        Where::Or(children) => {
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
    if condition.column.is_composite() && condition.comparison_operator != Exists {
        return render_composite(condition, scope);
    }
    let column = scope.qualified(condition.column.as_str());
    match condition.comparison_operator {
        In | NotIn => {
            let members = members_of(&condition.value);
            let negated = condition.comparison_operator == NotIn;
            if negated && members.iter().any(Value::is_null) {
                return "FALSE".to_owned();
            }
            let literals: Vec<String> = members
                .iter()
                .filter(|value| !value.is_null())
                .map(literal)
                .collect();
            if literals.is_empty() {
                return if negated { "TRUE" } else { "FALSE" }.to_owned();
            }
            let keyword = if negated { "NOT IN" } else { "IN" };
            format!("{column} {keyword} ({})", literals.join(", "))
        }
        Exists => scope.exists(condition),
        Is if condition.value.is_null() => format!("{column} IS NULL"),
        IsNot if condition.value.is_null() => format!("{column} IS NOT NULL"),
        _ if condition.value.is_null() => "FALSE".to_owned(),
        Is | IsNot => "FALSE".to_owned(),
        Eq => format!("{column} = {}", literal(&condition.value)),
        Neq => format!("{column} <> {}", literal(&condition.value)),
        Gt => format!("{column} > {}", literal(&condition.value)),
        Gte => format!("{column} >= {}", literal(&condition.value)),
        Lt => format!("{column} < {}", literal(&condition.value)),
        Lte => format!("{column} <= {}", literal(&condition.value)),
    }
}

/// A leaf on a composite key as a row constructor compared whole, where a tuple the key could never equal makes the leaf false.
fn render_composite(condition: &Condition, scope: &Scope<'_>) -> String {
    use ComparisonOperator::*;
    let parts: Vec<&str> = condition.column.parts().collect();
    let columns: Vec<String> = parts.iter().map(|part| scope.qualified(part)).collect();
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
        let literals: Vec<String> = components.iter().map(literal).collect();
        Some(format!("({})", literals.join(", ")))
    };
    match condition.comparison_operator {
        Eq => tuple(&condition.value).map_or_else(
            || "FALSE".to_owned(),
            |literal| format!("{row} = {literal}"),
        ),
        Neq => tuple(&condition.value).map_or_else(
            || "FALSE".to_owned(),
            |literal| format!("({row} <> {literal} AND {present})"),
        ),
        In | NotIn => {
            let members = members_of(&condition.value);
            let negated = condition.comparison_operator == NotIn;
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

/// The members of an `IN` operand: a list's items, a shared set's members, or the lone value.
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
        Value::List(_) | Value::Set(_) => "NULL".to_owned(),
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
