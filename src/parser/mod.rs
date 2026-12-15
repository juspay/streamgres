//! SQL text → query model.
//!
//! Clients speak SQL-shaped text; the engine speaks [`crate::model`]. This
//! module is the boundary. Parsing is schema-aware — queries reference
//! tables by name and writes split primary-key values from row data, so
//! every entry point takes a [`Catalog`] (the single home of the schema) to
//! resolve tables, validate column names, coerce literal types, and know
//! which columns form the primary key.
//!
//! ```text
//! query     := read | write
//! read      := SELECT '*' FROM ident [WHERE filter]
//!              [ORDER BY column [ASC | DESC] (, column [ASC | DESC])*] [LIMIT integer]
//! write     := INSERT INTO ident '(' ident (',' ident)* ')' VALUES row
//!            | UPDATE ident SET assign (',' assign)* WHERE filter
//!            | DELETE FROM ident WHERE filter
//! row       := '(' value (',' value)* ')'
//! assign    := ident '=' value
//! filter    := conjunct (OR conjunct)*
//! conjunct  := primary (AND primary)*
//! primary   := '(' filter ')' | condition | TRUE | FALSE
//! condition := column ('=' | '!=' | '<>' | '>' | '>=' | '<' | '<=') value
//!            | column [NOT] IN '(' [value (',' value)*] ')'
//!            | column IS [NOT] NULL
//! column    := ident
//! value     := NULL | TRUE | FALSE | number | string
//!            | '[' [value (',' value)*] ']'
//! ```
//!
//! Keywords are case-insensitive; identifiers are bare words; strings are
//! single-quoted with `''` for an embedded quote; `TRUE` / `FALSE` as a
//! filter parse to the vacuous `AND(vec![])` / `OR(vec![])`.
//!
//! The grammar and restrictions below describe [`parse`]: the single-table
//! reads and writes of the in-process engine API ([`parse_read`],
//! [`parse_write`]). The embedded cache reads with [`parse_select`], whose
//! projection, bind and join grammar is documented in `select`. The two
//! share filter parsing and validation.
//!
//! # Single-table restrictions
//!
//! - Single table only — `LEFT JOIN` is recognised and refused.
//! - Writes address **exactly one row by primary key**: the `WHERE` of an
//!   `UPDATE` / `DELETE` must be a conjunction of `pkey_column = value`
//!   conditions covering the whole primary key. Predicate writes ("set all
//!   OPEN tickets to DONE") arrive with the storage connector.
//! - `UPDATE` must `SET` every non-pkey column (the engine's full-row-image
//!   constraint, see [`crate::model::UpdateQuery`]); setting a pkey column
//!   is refused (that is a delete + insert, not an update).
//! - `INSERT` is single-row and must provide every pkey column; other
//!   columns may be omitted and then behave like `NULL` under predicates.
//! - Write values are checked against the catalog: each literal is coerced
//!   to its column's declared [`ValueType`] (numeric literals are typed by
//!   spelling, so `1.0` into an `Int` column becomes `Int(1)`); mismatches
//!   and `NULL` primary-key values are rejected. Row identity is
//!   variant-exact, so an uncoerced `Float(1.0)` key would silently miss
//!   the row stored under `Int(1)`.
//! - A `SELECT` without `ORDER BY` defaults to the first declared pkey
//!   column ascending, and without `LIMIT` to `u32::MAX` — the model makes
//!   both mandatory (see "Design notes" in docs/server.md).
//! - `(` / `[` nesting is capped at [`MAX_NESTING_DEPTH`] levels so
//!   pathological input returns an error instead of overflowing the stack.

use std::fmt;

use crate::model::{
    ComparisonOperator, Condition, DbColumn, DbTable, Order, OrderBy, Value, ValueType,
    Where,
};
use crate::sync::pg::binary;

/// Hard cap on `(` / `[` nesting depth. The parser descends recursively, so
/// without a bound a client-supplied string with thousands of nested parens
/// would overflow the stack and abort the whole process.
pub const MAX_NESTING_DEPTH: usize = 128;

/// The authoritative table schemas live in the model; re-exported here
/// because the parser is their primary consumer.
pub use crate::model::Catalog;

mod prepared;
mod select;
pub(crate) use prepared::PreparedSelect;
use prepared::{Operand, Predicate};
pub(crate) use select::ResultPlan;
pub use select::{Projection, Select};
#[cfg(test)]
pub(crate) use select::parse_select;

/// A lex or parse failure, positioned for caret rendering by [`point_at`].
///
/// - `message`: what went wrong, phrased for the human who typed the query.
/// - `position`: byte offset into the input where the offending token starts.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ParseError {
    pub message: String,
    pub position: usize,
}

impl fmt::Display for ParseError {
    /// Renders as `message (at byte N)`.
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{} (at byte {})", self.message, self.position)
    }
}

impl std::error::Error for ParseError {}

/// One lexed token.
///
/// - `Word`: identifiers and keywords alike; keywords match case-insensitively.
/// - `Quoted`: a double-quoted identifier, never a keyword.
/// - `Param`: a `$n` bind parameter, by its 1-based number.
/// - `Str`: the unquoted content of a single-quoted string literal.
/// - `Num`: raw numeric text; the parser decides int vs float.
/// - `Sym`: operators and punctuation, normalised (`<>` lexes as `!=`).
/// - `Eof`: end of input; always the final token.
#[derive(Debug, Clone, PartialEq)]
enum Tok {
    Word(String),
    Quoted(String),
    Param(usize),
    Str(String),
    Num(String),
    Sym(&'static str),
    Eof,
}

/// A token plus the byte offset where it starts, for error positions.
struct Spanned {
    tok: Tok,
    at: usize,
}

/// Tokenise `source`; the result always ends with [`Tok::Eof`].
///
/// A `.` only continues a number when a digit follows, so `1.5` lexes as
/// one number without capturing a stray dot. Inside a string literal a
/// doubled quote is an escaped one; a lone quote ends the string.
#[allow(clippy::too_many_lines)]
fn lex(source: &str) -> Result<Vec<Spanned>, ParseError> {
    let mut tokens = Vec::new();
    let mut chars = source.char_indices().peekable();

    while let Some(&(at, c)) = chars.peek() {
        if c.is_whitespace() {
            chars.next();
        } else if c.is_alphabetic() || c == '_' {
            let mut word = String::new();
            while let Some(&(_, c)) = chars.peek() {
                if c.is_alphanumeric() || c == '_' {
                    word.push(c);
                    chars.next();
                } else {
                    break;
                }
            }
            tokens.push(Spanned {
                tok: Tok::Word(word),
                at,
            });
        } else if c.is_ascii_digit() {
            let mut number = String::new();
            take_digits(&mut chars, &mut number);
            if peek_at_is(&chars, 0, '.') && next_is_digit(&chars, 1) {
                number.push('.');
                chars.next();
                take_digits(&mut chars, &mut number);
            }
            tokens.push(Spanned {
                tok: Tok::Num(number),
                at,
            });
        } else if c == '"' {
            chars.next();
            let mut name = String::new();
            loop {
                match chars.next() {
                    Some((_, '"')) if peek_at_is(&chars, 0, '"') => {
                        name.push('"');
                        chars.next();
                    }
                    Some((_, '"')) => break,
                    Some((_, c)) => name.push(c),
                    None => {
                        return Err(ParseError {
                            message: "unterminated quoted name".into(),
                            position: at,
                        });
                    }
                }
            }
            tokens.push(Spanned {
                tok: Tok::Quoted(name),
                at,
            });
        } else if c == '$' {
            chars.next();
            let mut digits = String::new();
            take_digits(&mut chars, &mut digits);
            let number = digits
                .parse::<usize>()
                .ok()
                .filter(|number| *number > 0)
                .ok_or(ParseError {
                    message: "expected a parameter number after `$`".into(),
                    position: at,
                })?;
            tokens.push(Spanned {
                tok: Tok::Param(number),
                at,
            });
        } else if c == '\'' {
            chars.next();
            let mut text = String::new();
            loop {
                match chars.next() {
                    Some((_, '\'')) => {
                        if peek_at_is(&chars, 0, '\'') {
                            text.push('\'');
                            chars.next();
                        } else {
                            break;
                        }
                    }
                    Some((_, c)) => text.push(c),
                    None => {
                        return Err(ParseError {
                            message: "unterminated string literal".into(),
                            position: at,
                        });
                    }
                }
            }
            tokens.push(Spanned {
                tok: Tok::Str(text),
                at,
            });
        } else {
            chars.next();
            let sym: &'static str = match c {
                '(' => "(",
                ')' => ")",
                '[' => "[",
                ']' => "]",
                ',' => ",",
                '*' => "*",
                '-' => "-",
                '=' => "=",
                '.' => ".",
                ';' => ";",
                ':' => {
                    if peek_at_is(&chars, 0, ':') {
                        chars.next();
                        "::"
                    } else {
                        return Err(ParseError {
                            message: "unexpected character `:`".into(),
                            position: at,
                        });
                    }
                }
                '>' => {
                    if peek_at_is(&chars, 0, '=') {
                        chars.next();
                        ">="
                    } else {
                        ">"
                    }
                }
                '<' => {
                    if peek_at_is(&chars, 0, '=') {
                        chars.next();
                        "<="
                    } else if peek_at_is(&chars, 0, '>') {
                        chars.next();
                        "!="
                    } else {
                        "<"
                    }
                }
                '!' => {
                    if peek_at_is(&chars, 0, '=') {
                        chars.next();
                        "!="
                    } else {
                        return Err(ParseError {
                            message: "expected `=` after `!`".into(),
                            position: at,
                        });
                    }
                }
                other => {
                    return Err(ParseError {
                        message: format!("unexpected character `{other}`"),
                        position: at,
                    });
                }
            };
            tokens.push(Spanned {
                tok: Tok::Sym(sym),
                at,
            });
        }
    }

    tokens.push(Spanned {
        tok: Tok::Eof,
        at: source.len(),
    });
    Ok(tokens)
}

/// The lexer's cursor: a peekable char-indices iterator over the input.
type Chars<'a> = std::iter::Peekable<std::str::CharIndices<'a>>;

/// Append the maximal run of ASCII digits at the cursor to `out`.
fn take_digits(chars: &mut Chars<'_>, out: &mut String) {
    while let Some(&(_, c)) = chars.peek() {
        if c.is_ascii_digit() {
            out.push(c);
            chars.next();
        } else {
            break;
        }
    }
}

/// Whether the character `ahead` positions past the cursor is `want`.
fn peek_at_is(chars: &Chars<'_>, ahead: usize, want: char) -> bool {
    chars.clone().nth(ahead).is_some_and(|(_, c)| c == want)
}

/// Whether the character `ahead` positions past the cursor is an ASCII digit.
fn next_is_digit(chars: &Chars<'_>, ahead: usize) -> bool {
    chars
        .clone()
        .nth(ahead)
        .is_some_and(|(_, c)| c.is_ascii_digit())
}

/// Recursive-descent parser over the lexed token stream.
///
/// - `tokens`: the lexed input, always ending with [`Tok::Eof`].
/// - `pos`: index of the current token.
/// - `depth`: current `(` / `[` nesting depth, bounded by [`MAX_NESTING_DEPTH`].
struct Parser {
    tokens: Vec<Spanned>,
    pos: usize,
    depth: usize,
}

/// One bind parameter as a Postgres client sends it: its type's OID and
/// its value in binary format, `None` for `NULL`.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct Bind {
    pub type_oid: u32,
    pub bytes: Option<Vec<u8>>,
}

impl Parser {
    /// The current token.
    fn peek(&self) -> &Tok {
        &self.tokens[self.pos].tok
    }

    /// Enter one nesting level; errors past [`MAX_NESTING_DEPTH`]. Callers
    /// decrement `self.depth` on the success path; error paths abandon the
    /// parse entirely, so an unwound counter is irrelevant there.
    fn descend(&mut self) -> Result<(), ParseError> {
        self.depth += 1;
        if self.depth > MAX_NESTING_DEPTH {
            self.err(format!(
                "nesting deeper than {MAX_NESTING_DEPTH} levels is not supported"
            ))
        } else {
            Ok(())
        }
    }

    /// Byte offset of the current token, for error positions.
    fn at(&self) -> usize {
        self.tokens[self.pos].at
    }

    /// Advance one token, never past the trailing [`Tok::Eof`].
    fn bump(&mut self) {
        if self.pos + 1 < self.tokens.len() {
            self.pos += 1;
        }
    }

    /// Build an `Err` positioned at the current token.
    fn err<T>(&self, message: impl Into<String>) -> Result<T, ParseError> {
        Err(ParseError {
            message: message.into(),
            position: self.at(),
        })
    }

    /// Human-readable rendering of the current token for error messages.
    fn describe(&self) -> String {
        match self.peek() {
            Tok::Word(word) => format!("`{word}`"),
            Tok::Quoted(name) => format!("`\"{name}\"`"),
            Tok::Param(number) => format!("`${number}`"),
            Tok::Str(text) => format!("string `{text}`"),
            Tok::Num(number) => format!("number `{number}`"),
            Tok::Sym(symbol) => format!("`{symbol}`"),
            Tok::Eof => "end of input".into(),
        }
    }

    /// Whether the current token is the keyword `word` (case-insensitive).
    fn is_word(&self, word: &str) -> bool {
        matches!(self.peek(), Tok::Word(found) if found.eq_ignore_ascii_case(word))
    }

    /// Consume the keyword `word` if it is current; reports whether it did.
    fn eat_word(&mut self, word: &str) -> bool {
        let found = self.is_word(word);
        if found {
            self.bump();
        }
        found
    }

    /// Require and consume the keyword `word`.
    fn expect_word(&mut self, word: &str) -> Result<(), ParseError> {
        if self.eat_word(word) {
            Ok(())
        } else {
            self.err(format!("expected `{word}`, found {}", self.describe()))
        }
    }

    /// Whether the current token is the symbol `symbol`.
    fn is_sym(&self, symbol: &str) -> bool {
        matches!(self.peek(), Tok::Sym(found) if *found == symbol)
    }

    /// Consume the symbol `symbol` if it is current; reports whether it did.
    fn eat_sym(&mut self, symbol: &str) -> bool {
        let found = self.is_sym(symbol);
        if found {
            self.bump();
        }
        found
    }

    /// Require and consume the symbol `symbol`.
    fn expect_sym(&mut self, symbol: &str) -> Result<(), ParseError> {
        if self.eat_sym(symbol) {
            Ok(())
        } else {
            self.err(format!("expected `{symbol}`, found {}", self.describe()))
        }
    }

    /// An identifier: a bare word as written, or a double-quoted name.
    fn ident(&mut self) -> Result<String, ParseError> {
        match self.peek().clone() {
            Tok::Word(word) | Tok::Quoted(word) => {
                self.bump();
                Ok(word)
            }
            _ => self.err(format!("expected a name, found {}", self.describe())),
        }
    }

    /// A dotted name of up to `parts` identifiers (`a`, `a.b`, `a.b.c`).
    fn dotted(&mut self, parts: usize) -> Result<Vec<String>, ParseError> {
        let mut names = vec![self.ident()?];
        while names.len() < parts && self.eat_sym(".") {
            names.push(self.ident()?);
        }
        Ok(names)
    }

    /// A table name, bare or schema-qualified, resolved against the
    /// catalog, where a table outside `public` is named `schema.table`.
    fn table<'c>(&mut self, catalog: &'c Catalog) -> Result<&'c DbTable, ParseError> {
        let at = self.at();
        let names = self.dotted(2)?;
        if names.iter().any(|name| name.contains('.')) {
            return Err(ParseError {
                message: "a dot inside a table or schema identifier is not supported".to_owned(),
                position: at,
            });
        }
        let name = match names.as_slice() {
            [schema, table] if schema == "public" => table.clone(),
            [schema, table] => format!("{schema}.{table}"),
            _ => names.concat(),
        };
        catalog.table(&name).ok_or(ParseError {
            message: format!("unknown table `{name}`"),
            position: at,
        })
    }

    /// A filter over the tables of `scope`, each condition tagged with the
    /// table it names. `OR` is the loosest binder, so it sits at the top.
    fn filter_in(&mut self, scope: &dyn Scope) -> Result<Tagged, ParseError> {
        let mut parts = vec![self.conjunct(scope)?];
        while self.eat_word("OR") {
            parts.push(self.conjunct(scope)?);
        }
        Ok(Tagged::group(parts, Tagged::Or))
    }

    /// `AND` chain of primaries; binds tighter than `OR`.
    fn conjunct(&mut self, scope: &dyn Scope) -> Result<Tagged, ParseError> {
        let mut parts = vec![self.primary(scope)?];
        while self.eat_word("AND") {
            parts.push(self.primary(scope)?);
        }
        Ok(Tagged::group(parts, Tagged::And))
    }

    /// A parenthesised filter, a `TRUE` / `FALSE` literal, or one condition.
    ///
    /// `TRUE` / `FALSE` parse to the identities: an empty `AND` is true, an
    /// empty `OR` is false.
    #[allow(clippy::too_many_lines)]
    fn primary(&mut self, scope: &dyn Scope) -> Result<Tagged, ParseError> {
        if self.eat_sym("(") {
            self.descend()?;
            let filter = self.filter_in(scope)?;
            self.expect_sym(")")?;
            self.depth -= 1;
            return Ok(filter);
        }
        if self.eat_word("TRUE") {
            return Ok(Tagged::And(Vec::new()));
        }
        if self.eat_word("FALSE") {
            return Ok(Tagged::Or(Vec::new()));
        }
        if self.eat_word("NOT") {
            let at = self.at();
            self.descend()?;
            let negated = self.primary(scope)?.negated();
            self.depth -= 1;
            return negated.ok_or(ParseError {
                message: "NOT of this condition is not supported".to_owned(),
                position: at,
            });
        }

        let (node, declared) = scope.resolve(self)?;
        let column = declared.name.clone();
        let tag = |condition: Predicate| Tagged::Condition(node, condition);
        let ends_condition = matches!(self.peek(), Tok::Eof | Tok::Sym(")" | ";"))
            || ["AND", "OR", "ORDER", "LIMIT", "OFFSET", "FOR"]
                .iter()
                .any(|word| self.is_word(word));
        if declared.r#type == ValueType::Bool && ends_condition {
            return Ok(tag(Predicate::new(
                column,
                ComparisonOperator::Eq,
                Value::Bool(true),
            )));
        }
        if self.eat_word("IS") {
            let comparison_operator = if self.eat_word("NOT") {
                ComparisonOperator::IsNot
            } else {
                ComparisonOperator::Is
            };
            if !self.eat_word("NULL") {
                return self.err(format!(
                    "expected NULL after IS [NOT], found {}",
                    self.describe()
                ));
            }
            return Ok(tag(Predicate {
                column,
                comparison_operator,
                value: Value::Null.into(),
            }));
        }
        let negated = self.eat_word("NOT");
        if self.eat_word("BETWEEN") {
            let low = self.operand(declared)?;
            self.expect_word("AND")?;
            let high = self.operand(declared)?;
            let within = Tagged::And(vec![
                tag(Predicate::new(column.clone(), ComparisonOperator::Gte, low)),
                tag(Predicate::new(column, ComparisonOperator::Lte, high)),
            ]);
            return match (negated, within.clone().negated()) {
                (false, _) => Ok(within),
                (true, Some(outside)) => Ok(outside),
                (true, None) => self.err("NOT BETWEEN is not supported here"),
            };
        }
        if self.eat_word("IN") {
            let comparison_operator = if negated {
                ComparisonOperator::NotIn
            } else {
                ComparisonOperator::In
            };
            return Ok(tag(Predicate {
                column,
                comparison_operator,
                value: self.value_list(declared)?,
            }));
        }
        if negated {
            return self.err(format!(
                "expected IN or BETWEEN after NOT, found {}",
                self.describe()
            ));
        }
        let comparison_operator = if self.eat_sym("=") {
            ComparisonOperator::Eq
        } else if self.eat_sym("!=") {
            ComparisonOperator::Neq
        } else if self.eat_sym(">=") {
            ComparisonOperator::Gte
        } else if self.eat_sym(">") {
            ComparisonOperator::Gt
        } else if self.eat_sym("<=") {
            ComparisonOperator::Lte
        } else if self.eat_sym("<") {
            ComparisonOperator::Lt
        } else {
            return self.err(format!(
                "expected a comparison operator, [NOT] IN, BETWEEN or IS [NOT] NULL after a column, found {}",
                self.describe()
            ));
        };
        let quantified = match comparison_operator {
            ComparisonOperator::Eq if self.eat_word("ANY") => Some(ComparisonOperator::In),
            ComparisonOperator::Neq if self.eat_word("ALL") => Some(ComparisonOperator::NotIn),
            _ if self.is_word("ANY") || self.is_word("ALL") => {
                return self.err("only `= ANY` and `!= ALL` are supported");
            }
            _ => None,
        };
        if let Some(comparison_operator) = quantified {
            self.expect_sym("(")?;
            let at = self.at();
            let Tok::Param(number) = *self.peek() else {
                return self.err("ANY / ALL take one array parameter");
            };
            self.bump();
            self.expect_sym(")")?;
            // A `NULL` array makes the comparison `NULL`, true of no row,
            // and so is its negation: a list holding one `NULL` is both.
            let value = Operand::Parameter {
                number,
                declared: declared.clone(),
                list: true,
                at,
            };
            return Ok(tag(Predicate {
                column,
                comparison_operator,
                value,
            }));
        }
        Ok(tag(Predicate {
            column,
            comparison_operator,
            value: self.operand(declared)?,
        }))
    }

    /// The parenthesised value list of `IN` / `NOT IN`.
    fn value_list(&mut self, declared: &DbColumn) -> Result<Operand, ParseError> {
        self.expect_sym("(")?;
        let mut items = Vec::new();
        if !self.is_sym(")") {
            items.push(self.operand(declared)?);
            while self.eat_sym(",") {
                items.push(self.operand(declared)?);
            }
        }
        self.expect_sym(")")?;
        Ok(Operand::List(items))
    }

    /// The value compared with `declared`: a bind parameter, or a literal,
    /// either brought to the column's type where the two differ only in
    /// form ([`coerce_read`]).
    fn operand(&mut self, declared: &DbColumn) -> Result<Operand, ParseError> {
        let at = self.at();
        if let Tok::Param(number) = *self.peek() {
            self.bump();
            return Ok(Operand::Parameter {
                number,
                declared: declared.clone(),
                list: false,
                at,
            });
        }
        let value = self.value()?;
        Ok(Operand::Literal(coerce_read(value, &declared.r#type)))
    }

    /// One literal: `NULL`, `TRUE` / `FALSE`, a (possibly `-`-negated)
    /// number, a single-quoted string, or a `[`-bracketed list.
    fn value(&mut self) -> Result<Value, ParseError> {
        let at = self.at();

        if self.eat_sym("[") {
            self.descend()?;
            let mut items = Vec::new();
            if !self.is_sym("]") {
                items.push(self.value()?);
                while self.eat_sym(",") {
                    items.push(self.value()?);
                }
            }
            self.expect_sym("]")?;
            self.depth -= 1;
            return Ok(Value::List(items));
        }

        let negative = self.eat_sym("-");
        match self.peek().clone() {
            Tok::Num(number) => {
                self.bump();
                let text = if negative {
                    format!("-{number}")
                } else {
                    number
                };
                // Postgres types a literal with a point or an exponent as numeric, so it stays exact until a column says otherwise.
                let parsed = if text.contains(['.', 'e', 'E']) {
                    crate::model::Numeric::parse(&text).map(Value::Numeric).ok()
                } else {
                    text.parse::<i64>().map(Value::Int).ok()
                };
                parsed.ok_or(ParseError {
                    message: format!("`{text}` is out of range"),
                    position: at,
                })
            }
            _ if negative => self.err(format!(
                "expected a number after `-`, found {}",
                self.describe()
            )),
            Tok::Str(text) => {
                self.bump();
                Ok(Value::String(text))
            }
            Tok::Word(word) if word.eq_ignore_ascii_case("NULL") => {
                self.bump();
                Ok(Value::Null)
            }
            Tok::Word(word) if word.eq_ignore_ascii_case("TRUE") => {
                self.bump();
                Ok(Value::Bool(true))
            }
            Tok::Word(word) if word.eq_ignore_ascii_case("FALSE") => {
                self.bump();
                Ok(Value::Bool(false))
            }
            _ => self.err(format!("expected a value, found {}", self.describe())),
        }
    }
}

/// The tables a filter's references resolve against.
trait Scope {
    /// The column the reference at the parser's position names: which of
    /// the scope's tables it is on, and its definition.
    fn resolve<'s>(&'s self, parser: &mut Parser) -> Result<(usize, &'s DbColumn), ParseError>;
}

/// Whether `qualifier`, written before a column, names the table the
/// catalog calls `table`: its catalog name, or, for a table outside
/// `public`, its bare name, which `FROM schema.table` gives it too.
pub(super) fn names_table(table: &str, qualifier: &str) -> bool {
    table == qualifier
        || table
            .rsplit_once('.')
            .is_some_and(|(_, bare)| bare == qualifier)
}

/// PostgreSQL binary parameters are already typed. Only known implicit
/// comparison families may share an engine value representation. OID zero
/// denotes a synthetic catalog without PostgreSQL metadata (engine tests).
fn comparison_types(column: u32, value: u32) -> bool {
    use binary::oid;
    if column == 0 || value == 0 || column == value {
        return true;
    }
    let integer = |oid| matches!(oid, oid::INT2 | oid::INT4 | oid::INT8);
    let float = |oid| matches!(oid, oid::FLOAT4 | oid::FLOAT8);
    let text = |oid| matches!(oid, oid::TEXT | oid::VARCHAR | oid::NAME);
    (integer(column) && integer(value))
        || (float(column) && (float(value) || integer(value) || value == oid::NUMERIC))
        || (column == oid::NUMERIC && integer(value))
        || (integer(column) && value == oid::NUMERIC)
        || (text(column) && text(value))
}

/// Bind `$number`, when its type compares with `declared` as Postgres
/// compares them; its value is not read (an array's header gives its
/// element type).
pub(super) fn typed_bind<'b>(
    binds: &'b [Bind],
    number: usize,
    declared: &DbColumn,
    list: bool,
    at: usize,
) -> Result<&'b Bind, ParseError> {
    let bind = number
        .checked_sub(1)
        .and_then(|index| binds.get(index))
        .ok_or(ParseError {
            message: format!("no value is bound for ${number}"),
            position: at,
        })?;
    let bound = if list {
        binary::bound_element(bind.type_oid, bind.bytes.as_deref())
    } else {
        Some(bind.type_oid)
    };
    if !bound.is_some_and(|oid| comparison_types(declared.type_oid, oid)) {
        return Err(ParseError {
            message: format!(
                "${number}: parameter and column types do not have a supported Postgres comparison"
            ),
            position: at,
        });
    }
    Ok(bind)
}

/// Bind parameter `number` decoded as one value or, for `ANY` and `ALL`,
/// as a list of values of the column's type.
pub(super) fn decode_bind(
    binds: &[Bind],
    number: usize,
    declared: &DbColumn,
    list: bool,
    at: usize,
) -> Result<Value, ParseError> {
    let bind = typed_bind(binds, number, declared, list, at)?;
    let Some(bytes) = &bind.bytes else {
        return Ok(Value::Null);
    };
    let decoded = if list {
        binary::decode(
            &ValueType::List(Box::new(declared.r#type.clone())),
            bind.type_oid,
            bytes,
        )
    } else {
        binary::decode(&declared.r#type, bind.type_oid, bytes)
    }
    .map_err(|error| ParseError {
        message: format!("${number}: {error}"),
        position: at,
    })?;
    Ok(coerce_read(decoded, &declared.r#type))
}

/// A predicate tree retaining its table identity and unbound operands.
#[derive(Debug, Clone)]
enum Tagged {
    Condition(usize, Predicate),
    And(Vec<Tagged>),
    Or(Vec<Tagged>),
}

impl Tagged {
    /// Every parameter's type checked against its column, no value read.
    fn check_types(&self, binds: &[Bind]) -> Result<(), ParseError> {
        match self {
            Tagged::Condition(_, predicate) => predicate.value.check_type(binds),
            Tagged::And(parts) | Tagged::Or(parts) => {
                parts.iter().try_for_each(|part| part.check_types(binds))
            }
        }
    }

    /// A lone part, or `parts` under `group`.
    fn group(mut parts: Vec<Tagged>, group: fn(Vec<Tagged>) -> Tagged) -> Tagged {
        if parts.len() == 1 {
            parts.pop().unwrap_or_else(|| group(Vec::new()))
        } else {
            group(parts)
        }
    }

    /// `NOT` of the filter, pushed down to its conditions: each takes the
    /// opposite operator and `AND` and `OR` change places. SQL's three
    /// values survive it, since a condition on a `NULL` holds under
    /// neither operator of a pair. `None` for a condition with no
    /// opposite.
    fn negated(self) -> Option<Tagged> {
        use ComparisonOperator::*;
        Some(match self {
            Tagged::Condition(node, condition) => {
                let comparison_operator = match condition.comparison_operator {
                    Eq => Neq,
                    Neq => Eq,
                    Gt => Lte,
                    Gte => Lt,
                    Lt => Gte,
                    Lte => Gt,
                    In => NotIn,
                    NotIn => In,
                    Is => IsNot,
                    IsNot => Is,
                    Exists => return None,
                };
                Tagged::Condition(
                    node,
                    Predicate {
                        comparison_operator,
                        ..condition
                    },
                )
            }
            Tagged::And(parts) => Tagged::Or(
                parts
                    .into_iter()
                    .map(Tagged::negated)
                    .collect::<Option<_>>()?,
            ),
            Tagged::Or(parts) => Tagged::And(
                parts
                    .into_iter()
                    .map(Tagged::negated)
                    .collect::<Option<_>>()?,
            ),
        })
    }

    /// Evaluates literals and parameters without reparsing the SQL shape.
    fn bind(&self, binds: &[Bind]) -> Result<Where, ParseError> {
        Ok(match self {
            Tagged::Condition(_, condition) => Where::Condition(condition.bind(binds)?),
            Tagged::And(parts) => Where::And(
                parts
                    .iter()
                    .map(|part| part.bind(binds))
                    .collect::<Result<_, _>>()?,
            ),
            Tagged::Or(parts) => Where::Or(
                parts
                    .iter()
                    .map(|part| part.bind(binds))
                    .collect::<Result<_, _>>()?,
            ),
        })
    }

    /// A type-independent filter for compile-time schema checks.
    fn validation(&self) -> Where {
        match self {
            Tagged::Condition(_, condition) => Where::Condition(Condition {
                column: condition.column.clone(),
                comparison_operator: condition.comparison_operator,
                value: condition.value.validation(),
            }),
            Tagged::And(parts) => Where::And(parts.iter().map(Tagged::validation).collect()),
            Tagged::Or(parts) => Where::Or(parts.iter().map(Tagged::validation).collect()),
        }
    }

    /// The one table every condition of this filter names; `None` when it
    /// names none or several.
    fn only_node(&self) -> Option<usize> {
        let mut found = None;
        let mut several = false;
        self.visit(&mut |node| match found {
            None => found = Some(node),
            Some(seen) if seen != node => several = true,
            Some(_) => {}
        });
        if several { None } else { found }
    }

    /// Whether no condition of the filter names a table: a constant
    /// (`TRUE`, `FALSE`, or the two combined).
    fn names_no_table(&self) -> bool {
        let mut any = false;
        self.visit(&mut |_| any = true);
        !any
    }

    /// The filter's top-level conjuncts.
    fn conjuncts(self) -> Vec<Tagged> {
        match self {
            Tagged::And(parts) => parts.into_iter().flat_map(Tagged::conjuncts).collect(),
            other => vec![other],
        }
    }

    fn visit(&self, each: &mut dyn FnMut(usize)) {
        match self {
            Tagged::Condition(node, _) => each(*node),
            Tagged::And(parts) | Tagged::Or(parts) => {
                for part in parts {
                    part.visit(each);
                }
            }
        }
    }
}

/// The implicit ORDER BY: the first declared pkey column, ascending. A
/// (degenerate) pkey-less table falls back to the alphabetically first
/// column name for determinism; a column-less table is an error.
fn default_order(table: &DbTable, at: usize) -> Result<OrderBy, ParseError> {
    let column = table
        .pkey_columns()
        .next()
        .or_else(|| table.columns.values().min_by_key(|column| &column.name))
        .ok_or(ParseError {
            message: format!(
                "table `{}` has no columns to default ORDER BY to — specify ORDER BY",
                table.name
            ),
            position: at,
        })?;
    Ok(OrderBy::new(column.name.clone(), Order::Asc))
}

/// A value compared with a column of `declared`, brought to the column's
/// type where the two are the same value in another form: an integer for
/// a float. Any other value is kept as it is and compares as itself.
fn coerce_read(value: Value, declared: &ValueType) -> Value {
    match (value, declared) {
        (Value::Int(int), ValueType::Float) => Value::Float(int as f64),
        (Value::Numeric(number), ValueType::Float) => Value::Float(number.to_f64()),
        (Value::Int(int), ValueType::Numeric) => Value::Numeric(crate::model::Numeric::from_i64(int)),
        (Value::List(items), ValueType::List(inner)) => Value::List(
            items
                .into_iter()
                .map(|item| coerce_read(item, inner))
                .collect(),
        ),
        // An IN list's items each meet the column's own type.
        (Value::List(items), scalar) => Value::List(
            items
                .into_iter()
                .map(|item| coerce_read(item, scalar))
                .collect(),
        ),
        (value, _) => value,
    }
}

