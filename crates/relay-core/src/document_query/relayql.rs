//! RelayQL version 1 translates a small declarative grammar into document plans.
use std::collections::{BTreeMap, BTreeSet};

use serde::Serialize;
use serde_json::Value;

use super::{
    DocumentEquality, DocumentPlan, DocumentQuery, DocumentQueryResult, DocumentRange,
    DocumentSelection, RelayQlParameterType, Tenant, plan::MAX_FILTER_TEXT_BYTES, validate_name,
};
use crate::{Error, Result};

const SYNTAX: Error = Error::Invalid("unsupported RelayQL v1 syntax");
const MAX_PREDICATES: usize = 8;

#[derive(Debug, Serialize)]
pub struct RelayQlPlan {
    pub version: u32,
    pub collection: String,
    pub query: DocumentQuery,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum SchemaStamp {
    Sqlite(i64),
    Native([u8; 32]),
}

#[derive(Clone, Copy)]
enum Slot {
    Equality(usize),
    Bound { index: usize, lower: bool },
}

/// Parsed scalar predicate positions. Indexes are selected for each execution.
pub struct PreparedRelayQl {
    plan: RelayQlPlan,
    declarations: BTreeMap<String, RelayQlParameterType>,
    bindings: Vec<(Slot, String)>,
}

impl PreparedRelayQl {
    pub fn collection(&self) -> &str {
        &self.plan.collection
    }

    /// Execute the saved syntax using current grants and the declared bindings.
    pub async fn execute(
        &self,
        tenant: &Tenant<'_>,
        schema: SchemaStamp,
        parameters: &BTreeMap<String, Value>,
    ) -> Result<DocumentQueryResult> {
        let query = self.bind(parameters)?;
        tenant
            .query_documents_guarded(self.plan.collection.clone(), query, Some(schema))
            .await
    }

    fn bind(&self, parameters: &BTreeMap<String, Value>) -> Result<DocumentQuery> {
        if self.declarations.len() != parameters.len() {
            return Err(Error::Invalid(
                "RelayQL parameter names do not match declarations",
            ));
        }
        for (name, kind) in &self.declarations {
            let value = parameters
                .get(name)
                .ok_or(Error::Invalid("missing RelayQL parameter"))?;
            check_scalar(value)?;
            let valid = match kind {
                RelayQlParameterType::Null => value.is_null(),
                RelayQlParameterType::Boolean => value.is_boolean(),
                RelayQlParameterType::Number => value.is_number(),
                RelayQlParameterType::Text => value.is_string(),
            };
            if !valid {
                return Err(Error::Invalid(
                    "RelayQL parameter type does not match declaration",
                ));
            }
        }
        let mut query = self.plan.query.clone();
        for (slot, name) in &self.bindings {
            let value = &parameters[name];
            match *slot {
                Slot::Equality(index) => query.filters[index].value = value.clone(),
                Slot::Bound { index, lower } => {
                    let range = &mut query.ranges[index];
                    let side = if lower {
                        &mut range.min
                    } else {
                        &mut range.max
                    };
                    *side = value.as_number().cloned();
                }
            }
        }
        Ok(query)
    }
}

pub fn prepare(
    statement: &str,
    scan_limit: u32,
    declarations: BTreeMap<String, RelayQlParameterType>,
) -> Result<PreparedRelayQl> {
    if declarations.len() > MAX_PREDICATES {
        return Err(Error::Invalid("RelayQL exceeds the parameter limit"));
    }
    let mut used = BTreeSet::new();
    let mut bindings = Vec::new();
    let plan = parse(statement, scan_limit, |name, slot| {
        let kind = declarations
            .get(name)
            .ok_or(Error::Invalid("missing RelayQL parameter declaration"))?;
        // Check static structure with the widest representable range. Dynamic
        // endpoint ordering and the planner's numeric rules run again on bind.
        let witness = match slot {
            Slot::Equality(_) => Value::Null,
            Slot::Bound { lower, .. } if *kind == RelayQlParameterType::Number => {
                Value::from(if lower { f64::MIN } else { f64::MAX })
            }
            Slot::Bound { .. } => {
                return Err(Error::Invalid("RelayQL range parameters must be numeric"));
            }
        };
        used.insert(name);
        bindings.push((slot, name.to_owned()));
        Ok(witness)
    })?;
    if used.len() != declarations.len() {
        return Err(Error::Invalid("unused RelayQL parameter declaration"));
    }
    DocumentPlan::compile(plan.query.clone())?;
    Ok(PreparedRelayQl {
        plan,
        declarations,
        bindings,
    })
}

struct Parser<'a>(&'a str);

impl<'a> Parser<'a> {
    fn symbol(&mut self, token: &str) -> bool {
        if let Some(tail) = self.0.trim_start().strip_prefix(token) {
            self.0 = tail;
            true
        } else {
            false
        }
    }

    fn require_symbol(&mut self, token: &str) -> Result<()> {
        self.symbol(token).then_some(()).ok_or(SYNTAX)
    }

    fn word(&mut self) -> Result<&'a str> {
        let input = self.0.trim_start();
        let length = input
            .bytes()
            .take_while(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'_'))
            .count();
        if length == 0 {
            return Err(SYNTAX);
        }
        let (word, tail) = input.split_at(length);
        self.0 = tail;
        Ok(word)
    }

    fn keyword(&mut self, expected: &str) -> bool {
        let before = self.0;
        if self
            .word()
            .is_ok_and(|word| word.eq_ignore_ascii_case(expected))
        {
            true
        } else {
            self.0 = before;
            false
        }
    }

    fn require_keyword(&mut self, keyword: &str) -> Result<()> {
        self.keyword(keyword).then_some(()).ok_or(SYNTAX)
    }

    fn fields(&mut self) -> Result<Vec<String>> {
        let mut fields = vec![self.word()?.to_owned()];
        while self.symbol(",") {
            if fields.len() == 4 {
                return Err(SYNTAX);
            }
            fields.push(self.word()?.to_owned());
        }
        Ok(fields)
    }

    fn scalar(
        &mut self,
        slot: Slot,
        resolve: &mut impl FnMut(&'a str, Slot) -> Result<Value>,
    ) -> Result<Value> {
        if self.symbol("$") {
            // The dollar sign and its name are one token.
            if self.0.starts_with(char::is_whitespace) {
                return Err(SYNTAX);
            }
            let name = self.word()?;
            let mut bytes = name.bytes();
            if name.len() > 64
                || !bytes
                    .next()
                    .is_some_and(|b| b.is_ascii_alphabetic() || b == b'_')
                || !bytes.all(|b| b.is_ascii_alphanumeric() || b == b'_')
            {
                return Err(SYNTAX);
            }
            return resolve(name, slot);
        }
        let input = self.0.trim_start();
        if !matches!(
            input.as_bytes().first(),
            Some(b'"' | b'-' | b'0'..=b'9' | b't' | b'f' | b'n')
        ) {
            return Err(SYNTAX);
        }
        let mut values = serde_json::Deserializer::from_str(input).into_iter::<Value>();
        let value = values.next().ok_or(SYNTAX)?.map_err(|_| SYNTAX)?;
        self.0 = &input[values.byte_offset()..];
        Ok(value)
    }
}

fn check_scalar(value: &Value) -> Result<()> {
    if value.is_array()
        || value.is_object()
        || value
            .as_str()
            .is_some_and(|text| text.len() > MAX_FILTER_TEXT_BYTES)
    {
        return Err(Error::Invalid(
            "expected a bounded scalar RelayQL parameter",
        ));
    }
    Ok(())
}

enum Selection {
    WholeDocument,
    Projection(Vec<String>),
    Summary(Option<String>),
}

pub fn compile(statement: &str, scan_limit: u32) -> Result<RelayQlPlan> {
    compile_with_parameters(statement, scan_limit, &BTreeMap::new())
}

/// Bind named JSON scalars in predicate value positions without rewriting the statement.
pub fn compile_with_parameters(
    statement: &str,
    scan_limit: u32,
    parameters: &BTreeMap<String, Value>,
) -> Result<RelayQlPlan> {
    let plan = parse_bound(statement, scan_limit, parameters)?;
    DocumentPlan::compile(plan.query.clone())?;
    Ok(plan)
}

fn parse_bound(
    statement: &str,
    scan_limit: u32,
    parameters: &BTreeMap<String, Value>,
) -> Result<RelayQlPlan> {
    if parameters.len() > MAX_PREDICATES {
        return Err(Error::Invalid("RelayQL exceeds the parameter limit"));
    }
    let mut used = BTreeSet::new();
    let plan = parse(statement, scan_limit, |name, _| {
        let value = parameters
            .get(name)
            .ok_or(Error::Invalid("missing RelayQL parameter"))?;
        check_scalar(value)?;
        used.insert(name);
        Ok(value.clone())
    })?;
    if used.len() != parameters.len() {
        return Err(Error::Invalid("unused RelayQL parameter"));
    }
    Ok(plan)
}

fn parse<'a>(
    statement: &'a str,
    scan_limit: u32,
    mut resolve: impl FnMut(&'a str, Slot) -> Result<Value>,
) -> Result<RelayQlPlan> {
    if statement.len() > 16 * 1024 {
        return Err(Error::Invalid("RelayQL statement exceeds 16 KiB"));
    }
    let mut parser = Parser(statement);
    parser.require_keyword("select")?;
    let output = if parser.symbol("*") {
        Selection::WholeDocument
    } else if parser.keyword("count") {
        parser.require_symbol("(")?;
        parser.require_symbol("*")?;
        parser.require_symbol(")")?;
        Selection::Summary(None)
    } else if ["stats", "sum", "min", "max", "avg"]
        .iter()
        .any(|function| parser.keyword(function))
    {
        parser.require_symbol("(")?;
        let field = parser.word()?.to_owned();
        parser.require_symbol(")")?;
        Selection::Summary(Some(field))
    } else {
        Selection::Projection(parser.fields()?)
    };
    parser.require_keyword("from")?;
    let collection = parser.word()?.to_owned();
    validate_name(&collection)?;
    let (mut filters, mut ranges) = (Vec::new(), Vec::<DocumentRange>::new());
    if parser.keyword("where") {
        for index in 0..MAX_PREDICATES {
            let field = parser.word()?.to_owned();
            if parser.symbol("=") {
                filters.push(DocumentEquality {
                    field,
                    value: parser.scalar(Slot::Equality(filters.len()), &mut resolve)?,
                });
            } else {
                let lower = if parser.symbol(">=") {
                    true
                } else {
                    parser.require_symbol("<=")?;
                    false
                };
                let range_index = ranges
                    .iter()
                    .position(|range| range.field == field)
                    .unwrap_or_else(|| {
                        ranges.push(DocumentRange {
                            field,
                            min: None,
                            max: None,
                        });
                        ranges.len() - 1
                    });
                let slot = Slot::Bound {
                    index: range_index,
                    lower,
                };
                let Value::Number(value) = parser.scalar(slot, &mut resolve)? else {
                    return Err(SYNTAX);
                };
                let range = &mut ranges[range_index];
                let side = if lower {
                    &mut range.min
                } else {
                    &mut range.max
                };
                if side.replace(value).is_some() {
                    return Err(SYNTAX);
                }
            }
            if !parser.keyword("and") {
                break;
            }
            if index + 1 == MAX_PREDICATES {
                return Err(SYNTAX);
            }
        }
    }
    let group_by = if parser.keyword("group") {
        parser.require_keyword("by")?;
        parser.fields()?
    } else {
        Vec::new()
    };
    let ordered = parser.keyword("order");
    if ordered {
        parser.require_keyword("by")?;
        parser.require_keyword("id")?;
        parser.keyword("asc");
    }
    let limit = parser
        .keyword("limit")
        .then(|| parser.word()?.parse::<u32>().map_err(|_| SYNTAX))
        .transpose()?;
    if !parser.0.trim().is_empty() {
        return Err(SYNTAX);
    }
    let select = match output {
        Selection::WholeDocument if group_by.is_empty() => DocumentSelection::IndexedRecords {
            limit: limit.unwrap_or(8),
        },
        Selection::Projection(fields) if group_by.is_empty() => {
            DocumentSelection::ProjectedRecords {
                fields,
                limit: limit.unwrap_or(8),
            }
        }
        Selection::Summary(field) if !ordered => {
            if group_by.is_empty() {
                if limit.is_some() {
                    return Err(SYNTAX);
                }
                match field {
                    Some(field) => DocumentSelection::FullAggregate { field: Some(field) },
                    None => DocumentSelection::CoveredCount,
                }
            } else {
                DocumentSelection::GroupedAggregate {
                    group_by,
                    field,
                    group_limit: limit.unwrap_or(32),
                }
            }
        }
        _ => return Err(SYNTAX),
    };
    let query = DocumentQuery {
        after_id: None,
        through_id: None,
        scan_limit,
        filters,
        ranges,
        select,
    };
    Ok(RelayQlPlan {
        version: 1,
        collection,
        query,
    })
}

impl Tenant<'_> {
    pub async fn relayql(&self, statement: &str, scan_limit: u32) -> Result<DocumentQueryResult> {
        self.relayql_with_parameters(statement, scan_limit, &BTreeMap::new())
            .await
    }

    pub async fn relayql_with_parameters(
        &self,
        statement: &str,
        scan_limit: u32,
        parameters: &BTreeMap<String, Value>,
    ) -> Result<DocumentQueryResult> {
        let plan = parse_bound(statement, scan_limit, parameters)?;
        self.query_documents(plan.collection, plan.query).await
    }
}
