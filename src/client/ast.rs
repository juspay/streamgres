//! Zero's query AST, as the application server returns it, translated
//! into the engine's query tree: `related` edges become LEFT joins,
//! `EXISTS` subqueries in the filter become INNER joins driven from the
//! sub (the planner may flip them) with an `EXISTS` leaf in their place, a
//! keyset `start` becomes the `WHERE` it means, the
//! root's `limit` becomes its window and a `related` node's `limit` its
//! window per parent row (the engine's driven windows), the primary key is
//! appended to the ordering when absent so pages are deterministic, and
//! every literal is coerced to its column's catalog type, and a
//! correlation on several columns joins on a composite key. Subqueries Zero
//! marks as permission checks are registered but their parts are not
//! shipped to the client, the way zero-cache withholds them. Two `EXISTS`
//! tests beside each other under a node's `AND`, on the same to-one
//! relationship, are one test of both conditions ([`merge_exists`]).

use std::borrow::Cow;
use std::collections::{HashMap, HashSet};

use serde::Deserialize;
use serde_json::Value as Json;

use crate::ivm::QueryPart;
use crate::model::ComparisonOperator::{EQ, GT, GTE, IN, LT, LTE, NEQ, NOT_IN};
use crate::model::{
    Catalog, ColumnName, ComparisonOperator, DbTable, Join, MultiTableReadQuery, Order, OrderBy,
    SingleTableReadQuery, Value, ValueType, Where,
};

/// One query node.
#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Ast {
    pub table: String,
    #[serde(default, rename = "where")]
    pub filter: Option<Box<Condition>>,
    #[serde(default)]
    pub related: Vec<CorrelatedSubquery>,
    #[serde(default)]
    pub limit: Option<f64>,
    #[serde(default)]
    pub order_by: Vec<(String, String)>,
    #[serde(default)]
    pub start: Option<Bound>,
}

/// A keyset cursor: the row to start after (or at).
#[derive(Debug, Clone, Deserialize)]
pub struct Bound {
    pub row: serde_json::Map<String, Json>,
    #[serde(default)]
    pub exclusive: bool,
}

/// A predicate node.
#[derive(Debug, Clone, Deserialize)]
#[serde(tag = "type", rename_all = "camelCase")]
pub enum Condition {
    Simple {
        op: String,
        left: Operand,
        right: Operand,
    },
    And {
        conditions: Vec<Condition>,
    },
    Or {
        conditions: Vec<Condition>,
    },
    CorrelatedSubquery {
        related: CorrelatedSubquery,
        op: String,
    },
}

/// One side of a comparison.
#[derive(Debug, Clone, Deserialize)]
#[serde(tag = "type", rename_all = "camelCase")]
pub enum Operand {
    Literal {
        value: Json,
    },
    Column {
        name: String,
    },
    Static {
        #[serde(default)]
        anchor: Option<String>,
        #[serde(default)]
        field: Json,
    },
}

/// A subquery joined to its parent on one column pair.
#[derive(Debug, Clone, Deserialize)]
pub struct CorrelatedSubquery {
    pub correlation: Correlation,
    pub subquery: Box<Ast>,
    #[serde(default)]
    pub hidden: Option<bool>,
    #[serde(default)]
    pub system: Option<String>,
}

/// The join columns of a subquery.
#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Correlation {
    pub parent_field: Vec<String>,
    pub child_field: Vec<String>,
}

/// One to-one relationship an `EXISTS` tests, as [`merge_exists`] groups
/// them: the parent columns, the child columns and the child table.
type Relationship<'a> = (&'a [String], &'a [String], &'a str);

/// A translated query: the tree to register, the parts whose rows stay
/// on the server (permission subqueries), and, when a page of it has a
/// keyset cursor, the same tree with every cursor left out — what the
/// planner estimates its sizes on, so a page turn asks nothing a first
/// page did not.
#[derive(Debug, Clone)]
pub struct Translated {
    pub query: MultiTableReadQuery,
    pub hidden: HashSet<QueryPart>,
    pub uncursored: Option<MultiTableReadQuery>,
}

/// Translate `ast` against `catalog`; an error says what the engine
/// cannot run.
pub fn translate(ast: &Ast, catalog: &Catalog) -> Result<Translated, String> {
    let mut hidden = HashSet::new();
    let query = node(ast, Vec::new(), false, catalog, &mut hidden)?;
    let uncursored = match without_cursors(ast) {
        Some(plain) => Some(node(&plain, Vec::new(), false, catalog, &mut HashSet::new())?),
        None => None,
    };
    Ok(Translated {
        query,
        hidden,
        uncursored,
    })
}

/// `ast` with the cursor of every page in it (its own and its related
/// subqueries'; an `EXISTS` has none) left out, when it has one.
fn without_cursors(ast: &Ast) -> Option<Ast> {
    fn has(ast: &Ast) -> bool {
        ast.start.is_some() || ast.related.iter().any(|sub| has(&sub.subquery))
    }
    fn clear(ast: &mut Ast) {
        ast.start = None;
        for sub in &mut ast.related {
            clear(&mut sub.subquery);
        }
    }
    has(ast).then(|| {
        let mut plain = ast.clone();
        clear(&mut plain);
        plain
    })
}

/// Build the tree below `ast` at `path`.
fn node(
    ast: &Ast,
    path: Vec<usize>,
    concealed: bool,
    catalog: &Catalog,
    hidden: &mut HashSet<QueryPart>,
) -> Result<MultiTableReadQuery, String> {
    let table = catalog
        .table(&ast.table)
        .ok_or_else(|| format!("unknown table `{}`", ast.table))?;
    let part = QueryPart::try_new(&path).ok_or_else(|| {
        format!(
            "the query nests deeper than {} joins under `{}`",
            QueryPart::MAX_DEPTH,
            ast.table
        )
    })?;
    if concealed {
        hidden.insert(part);
    }
    let merged = ast
        .filter
        .as_deref()
        .map(|condition| merge_exists(condition, catalog));
    let mut inner: Vec<&CorrelatedSubquery> = Vec::new();
    let filter = match &merged {
        Some(condition) => translate_condition(condition, table, &mut inner)?,
        None => Where::AND(Vec::new()),
    };
    let mut order = Vec::with_capacity(ast.order_by.len() + table.pkey.len());
    for (column, direction) in &ast.order_by {
        if table.column(column).is_none() {
            return Err(format!(
                "unknown column `{}.{column}` in ORDER BY",
                ast.table
            ));
        }
        let direction = match direction.as_str() {
            "asc" => Order::ASC,
            "desc" => Order::DESC,
            other => return Err(format!("unknown sort direction `{other}`")),
        };
        order.push(OrderBy::new(column.as_str(), direction));
    }
    for key in &table.pkey {
        if !order.iter().any(|clause| clause.column == *key) {
            order.push(OrderBy::new(key.clone(), Order::ASC));
        }
    }
    let filter = match &ast.start {
        Some(bound) => {
            let cursor = keyset(bound, &order, table)?;
            if matches!(&filter, Where::AND(children) if children.is_empty()) {
                cursor
            } else {
                collapse(vec![filter, cursor])
            }
        }
        None => filter,
    };
    let limit = match ast.limit {
        Some(limit) => limit.max(0.0).min(u32::MAX as f64) as u32,
        None => u32::MAX,
    };
    let main_table = SingleTableReadQuery::new(table.name.clone(), normalize(filter), order, limit);
    let left_count = ast.related.len();
    let mut joins = Vec::with_capacity(left_count + inner.len());
    for (index, sub) in ast.related.iter().enumerate() {
        let mut child_path = path.clone();
        child_path.push(index);
        joins.push(edge(
            sub, table, child_path, concealed, false, catalog, hidden,
        )?);
    }
    for (offset, sub) in inner.iter().enumerate() {
        let mut child_path = path.clone();
        child_path.push(left_count + offset);
        joins.push(edge(
            sub, table, child_path, concealed, true, catalog, hidden,
        )?);
    }
    Ok(MultiTableReadQuery::new(main_table, joins))
}

/// `condition` with the `EXISTS` tests that are direct children of its
/// `AND` merged wherever two or more test the same to-one relationship:
/// the same parent column, the same child table and the same child
/// column, that column being the child table's single-column primary
/// key. Each parent row reaches exactly one child row there, so "a
/// channel that is a DM exists" and "a channel I may see exists" are one
/// test, "a channel that is a DM and I may see exists", whose count is
/// what the two share rather than either alone, and whose rows the
/// engine reads once. A test inside an `OR`, one on a one-to-many
/// relationship, or two with different correlations are left as they
/// are; so is a condition that is not an `AND`. Merged before
/// translation, so the leaf numbering, the part paths and the hidden
/// parts all follow from the merged tree.
fn merge_exists<'a>(condition: &'a Condition, catalog: &Catalog) -> Cow<'a, Condition> {
    let Condition::And { conditions } = condition else {
        return Cow::Borrowed(condition);
    };
    let mut groups: Vec<(Relationship<'a>, Vec<usize>)> = Vec::new();
    for (index, child) in conditions.iter().enumerate() {
        let Some(sub) = exists_of(child).filter(|sub| to_one(sub, catalog)) else {
            continue;
        };
        let key = (
            sub.correlation.parent_field.as_slice(),
            sub.correlation.child_field.as_slice(),
            sub.subquery.table.as_str(),
        );
        match groups.iter_mut().find(|(held, _)| *held == key) {
            Some((_, members)) => members.push(index),
            None => groups.push((key, vec![index])),
        }
    }
    if groups.iter().all(|(_, members)| members.len() < 2) {
        return Cow::Borrowed(condition);
    }
    let mut merged: HashMap<usize, Condition> = HashMap::new();
    let mut dropped: HashSet<usize> = HashSet::new();
    for (_, members) in groups.iter().filter(|(_, members)| members.len() >= 2) {
        let subs: Vec<&CorrelatedSubquery> = members
            .iter()
            .filter_map(|&index| exists_of(&conditions[index]))
            .collect();
        merged.insert(
            members[0],
            Condition::CorrelatedSubquery {
                related: merge(&subs),
                op: "EXISTS".to_owned(),
            },
        );
        dropped.extend(members[1..].iter().copied());
    }
    Cow::Owned(Condition::And {
        conditions: conditions
            .iter()
            .enumerate()
            .filter(|(index, _)| !dropped.contains(index))
            .map(|(index, child)| merged.remove(&index).unwrap_or_else(|| child.clone()))
            .collect(),
    })
}

/// The subquery of an `EXISTS` condition.
fn exists_of(condition: &Condition) -> Option<&CorrelatedSubquery> {
    match condition {
        Condition::CorrelatedSubquery { related, op } if op == "EXISTS" => Some(related),
        _ => None,
    }
}

/// Whether `sub` joins its parent to at most one row: the child's
/// columns its table's primary key, whole and in order, and the subquery
/// a plain test (no page, order or cursor, as an `EXISTS` never has).
fn to_one(sub: &CorrelatedSubquery, catalog: &Catalog) -> bool {
    let (correlation, subquery) = (&sub.correlation, &sub.subquery);
    !correlation.child_field.is_empty()
        && correlation.parent_field.len() == correlation.child_field.len()
        && subquery.limit.is_none()
        && subquery.order_by.is_empty()
        && subquery.start.is_none()
        && catalog.table(&subquery.table).is_some_and(|table| {
            table.pkey.len() == correlation.child_field.len()
                && table
                    .pkey
                    .iter()
                    .zip(&correlation.child_field)
                    .all(|(key, column)| *key == column.as_str())
        })
}

/// One `EXISTS` for `members`, tests of the same to-one relationship:
/// the conjunction of their filters, their nested edges in order, hidden
/// only when every one of them is, and of the system they all share. A
/// member that was a permission check while the merged test is not keeps
/// its own nested subqueries marked as permission checks, so what it
/// withheld from the client stays withheld; the merged rows themselves
/// are shipped, as the member that was not a permission check shipped a
/// superset of them.
fn merge(members: &[&CorrelatedSubquery]) -> CorrelatedSubquery {
    let first = members[0];
    let system = members
        .iter()
        .map(|member| member.system.as_deref())
        .reduce(|shared, next| if shared == next { shared } else { None })
        .flatten()
        .map(str::to_owned);
    let mut filters = Vec::with_capacity(members.len());
    let mut related = Vec::new();
    for member in members {
        let mut subquery = (*member.subquery).clone();
        if system.is_none() && member.system.as_deref() == Some("permissions") {
            conceal(&mut subquery);
        }
        if let Some(filter) = subquery.filter.take() {
            filters.push(*filter);
        }
        related.append(&mut subquery.related);
    }
    let filter = match filters.len() {
        0 => None,
        1 => filters.pop(),
        _ => Some(Condition::And {
            conditions: filters,
        }),
    };
    CorrelatedSubquery {
        correlation: first.correlation.clone(),
        subquery: Box::new(Ast {
            table: first.subquery.table.clone(),
            filter: filter.map(Box::new),
            related,
            limit: None,
            order_by: Vec::new(),
            start: None,
        }),
        hidden: members
            .iter()
            .all(|member| member.hidden == Some(true))
            .then_some(true),
        system,
    }
}

/// Mark every subquery directly under `ast` as a permission check (the
/// translation conceals everything under one).
fn conceal(ast: &mut Ast) {
    for sub in &mut ast.related {
        sub.system = Some("permissions".to_owned());
    }
    if let Some(filter) = ast.filter.as_deref_mut() {
        conceal_condition(filter);
    }
}

/// [`conceal`] for the subqueries inside a condition.
fn conceal_condition(condition: &mut Condition) {
    match condition {
        Condition::Simple { .. } => {}
        Condition::And { conditions } | Condition::Or { conditions } => {
            conditions.iter_mut().for_each(conceal_condition);
        }
        Condition::CorrelatedSubquery { related, .. } => {
            related.system = Some("permissions".to_owned());
        }
    }
}

/// One join edge and the subtree under it: a LEFT edge for `related`, an
/// INNER edge driven from the sub for `EXISTS`. A correlation on several
/// columns joins on a composite key ([`ColumnName::composite`]), one name
/// for the columns on each side.
fn edge(
    sub: &CorrelatedSubquery,
    parent: &DbTable,
    child_path: Vec<usize>,
    concealed_parent: bool,
    is_inner: bool,
    catalog: &Catalog,
    hidden: &mut HashSet<QueryPart>,
) -> Result<Join, String> {
    let (parent_key, child_key) =
        correlation_keys(&sub.correlation, parent, catalog, &sub.subquery.table)?;
    let concealed = concealed_parent || sub.system.as_deref() == Some("permissions");
    let child = node(&sub.subquery, child_path, concealed, catalog, hidden)?;
    Ok(if is_inner {
        Join::inner(child, parent_key, child_key)
    } else {
        Join::left(child, parent_key, child_key)
    })
}

/// The keys the two sides of `correlation` join on, each column checked
/// against its table: the parent's against `parent`, the child's against
/// `child_table`. Both sides must name the same number of columns, at
/// least one.
fn correlation_keys(
    correlation: &Correlation,
    parent: &DbTable,
    catalog: &Catalog,
    child_table: &str,
) -> Result<(ColumnName, ColumnName), String> {
    if correlation.parent_field.is_empty() || correlation.child_field.is_empty() {
        return Err("a join without columns".to_owned());
    }
    if correlation.parent_field.len() != correlation.child_field.len() {
        return Err(format!(
            "a join of `{}` to `{child_table}` names {} parent columns and {} child columns",
            parent.name,
            correlation.parent_field.len(),
            correlation.child_field.len()
        ));
    }
    for column in &correlation.parent_field {
        if parent.column(column).is_none() {
            return Err(format!(
                "unknown column `{}.{column}` in a join",
                parent.name
            ));
        }
    }
    let child = catalog
        .table(child_table)
        .ok_or_else(|| format!("unknown table `{child_table}`"))?;
    for column in &correlation.child_field {
        if child.column(column).is_none() {
            return Err(format!("unknown column `{child_table}.{column}` in a join"));
        }
    }
    Ok((
        ColumnName::composite(&correlation.parent_field),
        ColumnName::composite(&correlation.child_field),
    ))
}

/// A predicate node as a `Where`; `EXISTS` subqueries are collected into
/// `inner`, numbered in order of appearance.
fn translate_condition<'a>(
    condition: &'a Condition,
    table: &DbTable,
    inner: &mut Vec<&'a CorrelatedSubquery>,
) -> Result<Where, String> {
    match condition {
        Condition::Simple { op, left, right } => simple(op, left, right, table),
        Condition::And { conditions } => Ok(Where::AND(
            conditions
                .iter()
                .map(|child| translate_condition(child, table, inner))
                .collect::<Result<_, _>>()?,
        )),
        Condition::Or { conditions } => Ok(Where::OR(
            conditions
                .iter()
                .map(|child| translate_condition(child, table, inner))
                .collect::<Result<_, _>>()?,
        )),
        Condition::CorrelatedSubquery { related, op } => match op.as_str() {
            "EXISTS" => {
                if related.correlation.parent_field.is_empty() {
                    return Err("an EXISTS without a join column".to_owned());
                }
                for column in &related.correlation.parent_field {
                    if table.column(column).is_none() {
                        return Err(format!(
                            "unknown column `{}.{column}` in EXISTS",
                            table.name
                        ));
                    }
                }
                let index = inner.len();
                inner.push(related);
                Ok(Where::exists(
                    ColumnName::composite(&related.correlation.parent_field),
                    index,
                ))
            }
            "NOT EXISTS" => Err("NOT EXISTS is not supported".to_owned()),
            other => Err(format!("unknown subquery operator `{other}`")),
        },
    }
}

/// One `column op literal` leaf.
fn simple(op: &str, left: &Operand, right: &Operand, table: &DbTable) -> Result<Where, String> {
    let Operand::Column { name } = left else {
        return Err("only a column can be compared".to_owned());
    };
    let column = table
        .column(name)
        .ok_or_else(|| format!("unknown column `{}.{name}`", table.name))?;
    let literal = match right {
        Operand::Literal { value } => value,
        Operand::Static { .. } => {
            return Err(format!(
                "an unresolved parameter reached the engine in a condition on `{name}`"
            ));
        }
        Operand::Column { .. } => {
            return Err("column-to-column comparisons are not supported".to_owned());
        }
    };
    let operator = match op {
        "=" => EQ,
        "!=" => NEQ,
        "<" => LT,
        ">" => GT,
        "<=" => LTE,
        ">=" => GTE,
        "IN" => IN,
        "NOT IN" => NOT_IN,
        "IS" => {
            return Ok(if literal.is_null() {
                Where::is_null(name.as_str())
            } else {
                Where::condition(name.as_str(), EQ, literal_value(literal, &column.r#type)?)
            });
        }
        "IS NOT" => {
            return Ok(if literal.is_null() {
                Where::is_not_null(name.as_str())
            } else {
                Where::condition(name.as_str(), NEQ, literal_value(literal, &column.r#type)?)
            });
        }
        "LIKE" | "ILIKE" | "NOT LIKE" | "NOT ILIKE" => {
            return Err(format!("{op} is not supported (a condition on `{name}`)"));
        }
        other => return Err(format!("unknown operator `{other}`")),
    };
    let value = if matches!(
        operator,
        ComparisonOperator::IN | ComparisonOperator::NOT_IN
    ) {
        let Json::Array(items) = literal else {
            return Err(format!("{op} on `{name}` needs a list"));
        };
        Value::List(
            items
                .iter()
                .map(|item| literal_value(item, &column.r#type))
                .collect::<Result<_, _>>()?,
        )
    } else {
        literal_value(literal, &column.r#type)?
    };
    Ok(Where::condition(name.as_str(), operator, value))
}

/// A JSON literal as the value a column of type `declared` compares
/// against. A JSON column's cells are the text `jsonb` writes, so a literal
/// against one, whatever its kind, is that text: the string `x` is `"x"`,
/// a number its digits, an object its canonical form.
fn literal_value(literal: &Json, declared: &ValueType) -> Result<Value, String> {
    Ok(match (literal, declared) {
        (Json::Null, _) => Value::Null,
        (Json::String(text), ValueType::Json) if text.contains('\0') => {
            return Err("a text value contains a NUL byte".to_owned());
        }
        (_, ValueType::Json) => Value::String(crate::sync::pg::text::jsonb_text(literal)),
        (Json::Bool(flag), _) => Value::Bool(*flag),
        (Json::Number(number), ValueType::Float) => {
            Value::Float(number.as_f64().unwrap_or(f64::NAN))
        }
        (Json::Number(number), ValueType::String) => Value::String(number.to_string()),
        (Json::Number(number), _) => match number.as_i64() {
            Some(int) => Value::Int(int),
            None => Value::Float(number.as_f64().unwrap_or(f64::NAN)),
        },
        (Json::String(text), _) if text.contains('\0') => {
            return Err("a text value contains a NUL byte".to_owned());
        }
        (Json::String(text), ValueType::Int | ValueType::Timestamp) => text
            .parse::<i64>()
            .map(Value::Int)
            .map_err(|_| format!("`{text}` is not a number"))?,
        (Json::String(text), ValueType::Float) => text
            .parse::<f64>()
            .map(Value::Float)
            .map_err(|_| format!("`{text}` is not a number"))?,
        (Json::String(text), _) => Value::String(text.clone()),
        (Json::Array(items), ValueType::List(inner)) => Value::List(
            items
                .iter()
                .map(|item| literal_value(item, inner))
                .collect::<Result<_, _>>()?,
        ),
        (Json::Array(items), _) => Value::List(
            items
                .iter()
                .map(|item| literal_value(item, declared))
                .collect::<Result<_, _>>()?,
        ),
        (Json::Object(_), _) => return Err("an object literal in a comparison".to_owned()),
    })
}

/// The `WHERE` a keyset cursor means over `order`: one branch per sort
/// column the cursor names (a cursor may stop short of the trailing
/// columns, the appended primary key in particular, and is then compared
/// on the prefix it has), earlier columns tied and the column itself
/// strictly past the cursor, plus the cursor row itself when inclusive.
fn keyset(bound: &Bound, order: &[OrderBy], table: &DbTable) -> Result<Where, String> {
    let mut keys = Vec::with_capacity(order.len());
    for clause in order {
        let name = clause.column.as_str();
        let Some(literal) = bound.row.get(name) else {
            break;
        };
        let declared = &table
            .column(name)
            .ok_or_else(|| format!("unknown column `{name}`"))?
            .r#type;
        keys.push((name, clause.direction, literal_value(literal, declared)?));
    }
    if keys.is_empty() {
        return Err("the cursor names none of the sort columns".to_owned());
    }
    let mut branches = Vec::with_capacity(keys.len() + 1);
    for (index, (column, direction, value)) in keys.iter().enumerate() {
        let op = match direction {
            Order::ASC => GT,
            Order::DESC => LT,
        };
        let mut conjuncts: Vec<Where> = keys[..index]
            .iter()
            .map(|(earlier, _, earlier_value)| {
                Where::condition(*earlier, EQ, earlier_value.clone())
            })
            .collect();
        conjuncts.push(Where::condition(*column, op, value.clone()));
        branches.push(collapse(conjuncts));
    }
    if !bound.exclusive {
        branches.push(collapse(
            keys.iter()
                .map(|(column, _, value)| Where::condition(*column, EQ, value.clone()))
                .collect(),
        ));
    }
    Ok(if branches.len() == 1 {
        branches.pop().expect("one branch")
    } else {
        Where::OR(branches)
    })
}

/// One part is itself; several are an `AND`; none is `TRUE`.
fn collapse(mut parts: Vec<Where>) -> Where {
    if parts.len() == 1 {
        parts.pop().expect("one part")
    } else {
        Where::AND(parts)
    }
}

/// Unwrap every single-child `AND` / `OR`.
fn normalize(filter: Where) -> Where {
    match filter {
        Where::Condition(condition) => Where::Condition(condition),
        Where::AND(children) => collapse(children.into_iter().map(normalize).collect()),
        Where::OR(children) => {
            let mut children: Vec<Where> = children.into_iter().map(normalize).collect();
            if children.len() == 1 {
                children.pop().expect("one child")
            } else {
                Where::OR(children)
            }
        }
    }
}

#[cfg(test)]
#[path = "ast_tests.rs"]
mod tests;
