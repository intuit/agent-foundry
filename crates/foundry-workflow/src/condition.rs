use foundry_core::{FoundryError, Result};
use serde_json::Value;

/// Resolves a dotted JSONPath like `$.input`, `$.steps.a.output`, or `$.steps.a.output.valid`.
pub fn resolve_jsonpath<'a>(path: &str, ctx: &'a Value) -> Option<&'a Value> {
    let trimmed = path.trim();
    if trimmed == "$" {
        return Some(ctx);
    }
    let rest = trimmed.strip_prefix("$.")?;
    let mut cur = ctx;
    for seg in rest.split('.') {
        if seg.is_empty() {
            return None;
        }
        cur = cur.get(seg)?;
    }
    Some(cur)
}

const MAX_CONDITION_TOKENS: usize = 256;
const MAX_GROUP_DEPTH: usize = 32;

#[derive(Debug, Clone, PartialEq)]
enum Tok {
    LParen,
    RParen,
    And,
    Or,
    Eq,
    Ne,
    Lt,
    Le,
    Gt,
    Ge,
    Path(String),
    Str(String),
    Int(i128),
    Float(f64),
    Bool(bool),
    Null,
}

fn validate_path_token(path: &str) -> Result<()> {
    if path == "$" {
        return Ok(());
    }
    let Some(rest) = path.strip_prefix("$.") else {
        return Err(FoundryError::BadRequest(format!(
            "invalid JSONPath {path:?}: must be '$' or start with '$.'"
        )));
    };
    if rest.is_empty() || rest.split('.').any(|seg| seg.is_empty()) {
        return Err(FoundryError::BadRequest(format!(
            "invalid JSONPath {path:?}: empty or trailing path segment"
        )));
    }
    Ok(())
}

fn tokenize(input: &str) -> Result<Vec<Tok>> {
    let bytes = input.as_bytes();
    let mut i = 0;
    let mut out = Vec::new();
    while i < bytes.len() {
        if out.len() >= MAX_CONDITION_TOKENS {
            return Err(FoundryError::BadRequest(format!(
                "condition exceeds maximum token limit ({MAX_CONDITION_TOKENS})"
            )));
        }
        let ch = input[i..].chars().next().unwrap();
        if ch.is_whitespace() {
            i += ch.len_utf8();
            continue;
        }
        if ch == '(' {
            out.push(Tok::LParen);
            i += 1;
        } else if ch == ')' {
            out.push(Tok::RParen);
            i += 1;
        } else if input[i..].starts_with("&&") {
            out.push(Tok::And);
            i += 2;
        } else if input[i..].starts_with("||") {
            out.push(Tok::Or);
            i += 2;
        } else if input[i..].starts_with("==") {
            out.push(Tok::Eq);
            i += 2;
        } else if input[i..].starts_with("!=") {
            out.push(Tok::Ne);
            i += 2;
        } else if input[i..].starts_with("<=") {
            out.push(Tok::Le);
            i += 2;
        } else if input[i..].starts_with(">=") {
            out.push(Tok::Ge);
            i += 2;
        } else if ch == '<' {
            out.push(Tok::Lt);
            i += 1;
        } else if ch == '>' {
            out.push(Tok::Gt);
            i += 1;
        } else if ch == '$' {
            let start = i;
            i += 1;
            while i < bytes.len() {
                let b = bytes[i] as char;
                if b.is_ascii_alphanumeric() || b == '.' || b == '_' || b == '-' {
                    i += 1;
                } else {
                    break;
                }
            }
            let path = &input[start..i];
            validate_path_token(path)?;
            out.push(Tok::Path(path.to_string()));
        } else if ch == '"' || ch == '\'' {
            let quote = ch;
            i += quote.len_utf8();
            let mut s = String::new();
            let mut closed = false;
            let mut chars = input[i..].char_indices().peekable();
            while let Some((rel, c)) = chars.next() {
                if c == '\\' {
                    if let Some((_, next)) = chars.next() {
                        match next {
                            'n' => s.push('\n'),
                            't' => s.push('\t'),
                            'r' => s.push('\r'),
                            other => s.push(other),
                        }
                    } else {
                        return Err(FoundryError::BadRequest(
                            "unterminated escape in string literal".into(),
                        ));
                    }
                } else if c == quote {
                    i += rel + c.len_utf8();
                    closed = true;
                    break;
                } else {
                    s.push(c);
                }
            }
            if !closed {
                return Err(FoundryError::BadRequest(
                    "unterminated string literal".into(),
                ));
            }
            out.push(Tok::Str(s));
        } else if ch == '-' || ch.is_ascii_digit() {
            let start = i;
            i += 1;
            let mut is_float = false;
            while i < bytes.len() {
                let b = bytes[i] as char;
                if b.is_ascii_digit() {
                    i += 1;
                } else if b == '.' {
                    is_float = true;
                    i += 1;
                } else {
                    break;
                }
            }
            let slice = &input[start..i];
            if !is_float {
                if let Ok(v) = slice.parse::<i64>() {
                    out.push(Tok::Int(v as i128));
                } else if let Ok(v) = slice.parse::<u64>() {
                    out.push(Tok::Int(v as i128));
                } else {
                    return Err(FoundryError::BadRequest(format!(
                        "integer literal out of range (must fit in i64..=u64): {slice:?}"
                    )));
                }
            } else {
                let num: f64 = slice
                    .parse()
                    .map_err(|_| FoundryError::BadRequest(format!("invalid number {slice:?}")))?;
                out.push(Tok::Float(num));
            }
        } else if ch.is_ascii_alphabetic() || ch == '_' {
            let start = i;
            i += 1;
            while i < bytes.len() {
                let b = bytes[i] as char;
                if b.is_ascii_alphanumeric() || b == '_' {
                    i += 1;
                } else {
                    break;
                }
            }
            match &input[start..i] {
                "true" => out.push(Tok::Bool(true)),
                "false" => out.push(Tok::Bool(false)),
                "null" => out.push(Tok::Null),
                other => {
                    return Err(FoundryError::BadRequest(format!(
                        "unexpected identifier {other:?} in condition"
                    )));
                }
            }
        } else {
            return Err(FoundryError::BadRequest(format!(
                "unexpected char {ch:?} in condition"
            )));
        }
    }
    Ok(out)
}

#[derive(Debug)]
enum Expr {
    Or(Box<Expr>, Box<Expr>),
    And(Box<Expr>, Box<Expr>),
    Cmp(Box<Expr>, Tok, Box<Expr>),
    Term(Tok),
}

struct Parser {
    tokens: Vec<Tok>,
    pos: usize,
    depth: usize,
}

impl Parser {
    fn peek(&self) -> Option<&Tok> {
        self.tokens.get(self.pos)
    }

    fn next(&mut self) -> Option<Tok> {
        if self.pos < self.tokens.len() {
            let t = self.tokens[self.pos].clone();
            self.pos += 1;
            Some(t)
        } else {
            None
        }
    }

    fn parse_or(&mut self) -> Result<Expr> {
        let mut lhs = self.parse_and()?;
        while matches!(self.peek(), Some(Tok::Or)) {
            self.next();
            let rhs = self.parse_and()?;
            lhs = Expr::Or(Box::new(lhs), Box::new(rhs));
        }
        Ok(lhs)
    }

    fn parse_and(&mut self) -> Result<Expr> {
        let mut lhs = self.parse_cmp()?;
        while matches!(self.peek(), Some(Tok::And)) {
            self.next();
            let rhs = self.parse_cmp()?;
            lhs = Expr::And(Box::new(lhs), Box::new(rhs));
        }
        Ok(lhs)
    }

    fn parse_cmp(&mut self) -> Result<Expr> {
        if matches!(self.peek(), Some(Tok::LParen)) {
            if self.depth >= MAX_GROUP_DEPTH {
                return Err(FoundryError::BadRequest(format!(
                    "condition exceeds maximum group nesting depth ({MAX_GROUP_DEPTH})"
                )));
            }
            self.depth += 1;
            self.next();
            let inner = self.parse_or()?;
            self.depth -= 1;
            if !matches!(self.next(), Some(Tok::RParen)) {
                return Err(FoundryError::BadRequest("expected closing ')'".into()));
            }
            return Ok(inner);
        }
        let lhs = self.parse_term()?;
        if matches!(
            self.peek(),
            Some(Tok::Eq | Tok::Ne | Tok::Lt | Tok::Le | Tok::Gt | Tok::Ge)
        ) {
            let op = self.next().unwrap();
            let rhs = self.parse_term()?;
            return Ok(Expr::Cmp(Box::new(lhs), op, Box::new(rhs)));
        }
        Ok(lhs)
    }

    fn parse_term(&mut self) -> Result<Expr> {
        match self.next() {
            Some(
                t @ (Tok::Path(_)
                | Tok::Str(_)
                | Tok::Int(_)
                | Tok::Float(_)
                | Tok::Bool(_)
                | Tok::Null),
            ) => Ok(Expr::Term(t)),
            other => Err(FoundryError::BadRequest(format!(
                "expected term in condition, got {other:?}"
            ))),
        }
    }
}

fn eval_expr(expr: &Expr, ctx: &Value) -> Result<Value> {
    match expr {
        Expr::Or(a, b) => {
            let va = eval_bool(a, ctx)?;
            if va {
                Ok(Value::Bool(true))
            } else {
                Ok(Value::Bool(eval_bool(b, ctx)?))
            }
        }
        Expr::And(a, b) => {
            let va = eval_bool(a, ctx)?;
            if !va {
                Ok(Value::Bool(false))
            } else {
                Ok(Value::Bool(eval_bool(b, ctx)?))
            }
        }
        Expr::Cmp(a, op, b) => {
            let va = eval_expr(a, ctx)?;
            let vb = eval_expr(b, ctx)?;
            let res = match op {
                Tok::Eq => values_equal(&va, &vb),
                Tok::Ne => !values_equal(&va, &vb),
                Tok::Lt => compare_ordered(&va, &vb)? < 0,
                Tok::Le => compare_ordered(&va, &vb)? <= 0,
                Tok::Gt => compare_ordered(&va, &vb)? > 0,
                Tok::Ge => compare_ordered(&va, &vb)? >= 0,
                _ => false,
            };
            Ok(Value::Bool(res))
        }
        Expr::Term(tok) => Ok(match tok {
            Tok::Path(p) => resolve_jsonpath(p, ctx).cloned().unwrap_or(Value::Null),
            Tok::Str(s) => Value::String(s.clone()),
            Tok::Int(n) => {
                if let Ok(i) = i64::try_from(*n) {
                    Value::Number(serde_json::Number::from(i))
                } else if let Ok(u) = u64::try_from(*n) {
                    Value::Number(serde_json::Number::from(u))
                } else {
                    serde_json::Number::from_f64(*n as f64)
                        .map(Value::Number)
                        .unwrap_or(Value::Null)
                }
            }
            Tok::Float(n) => serde_json::Number::from_f64(*n)
                .map(Value::Number)
                .unwrap_or(Value::Null),
            Tok::Bool(b) => Value::Bool(*b),
            Tok::Null => Value::Null,
            _ => Value::Null,
        }),
    }
}

fn eval_bool(expr: &Expr, ctx: &Value) -> Result<bool> {
    match eval_expr(expr, ctx)? {
        Value::Bool(b) => Ok(b),
        other => Err(FoundryError::BadRequest(format!(
            "condition must evaluate to boolean, got {other}"
        ))),
    }
}

fn as_exact_i128(n: &serde_json::Number) -> Option<i128> {
    if let Some(i) = n.as_i64() {
        Some(i as i128)
    } else {
        n.as_u64().map(|u| u as i128)
    }
}

fn compare_int_float(i: i128, f: f64) -> Option<std::cmp::Ordering> {
    if f.is_nan() {
        return None;
    }
    if f == f64::INFINITY {
        return Some(std::cmp::Ordering::Less);
    }
    if f == f64::NEG_INFINITY {
        return Some(std::cmp::Ordering::Greater);
    }
    // 2^127 is exact in IEEE-754 f64.
    const TWO_POW_127: f64 = 170141183460469231731687303715884105728.0;
    if f >= TWO_POW_127 {
        return Some(std::cmp::Ordering::Less);
    }
    if f < -TWO_POW_127 {
        return Some(std::cmp::Ordering::Greater);
    }
    let trunc = f.trunc();
    let fi = trunc as i128;
    match i.cmp(&fi) {
        std::cmp::Ordering::Equal => 0.0_f64.partial_cmp(&(f - trunc)),
        other => Some(other),
    }
}

fn compare_numbers(na: &serde_json::Number, nb: &serde_json::Number) -> Option<std::cmp::Ordering> {
    match (as_exact_i128(na), as_exact_i128(nb)) {
        (Some(ia), Some(ib)) => Some(ia.cmp(&ib)),
        (Some(ia), None) => compare_int_float(ia, nb.as_f64()?),
        (None, Some(ib)) => compare_int_float(ib, na.as_f64()?).map(std::cmp::Ordering::reverse),
        (None, None) => na.as_f64()?.partial_cmp(&nb.as_f64()?),
    }
}

fn values_equal(a: &Value, b: &Value) -> bool {
    match (a, b) {
        (Value::Number(na), Value::Number(nb)) => {
            compare_numbers(na, nb) == Some(std::cmp::Ordering::Equal)
        }
        _ => a == b,
    }
}

fn compare_ordered(a: &Value, b: &Value) -> Result<i8> {
    if let (Value::Number(na), Value::Number(nb)) = (a, b)
        && let Some(ord) = compare_numbers(na, nb)
    {
        return Ok(match ord {
            std::cmp::Ordering::Less => -1,
            std::cmp::Ordering::Equal => 0,
            std::cmp::Ordering::Greater => 1,
        });
    }
    if let (Some(sa), Some(sb)) = (a.as_str(), b.as_str()) {
        return Ok(match sa.cmp(sb) {
            std::cmp::Ordering::Less => -1,
            std::cmp::Ordering::Equal => 0,
            std::cmp::Ordering::Greater => 1,
        });
    }
    Err(FoundryError::BadRequest(format!(
        "cannot order {a} and {b}"
    )))
}

fn parse_condition(cond: &str) -> Result<Option<Expr>> {
    let trimmed = cond.trim();
    if trimmed.is_empty() {
        return Ok(None);
    }
    let tokens = tokenize(trimmed)?;
    let mut parser = Parser {
        tokens,
        pos: 0,
        depth: 0,
    };
    let root = parser.parse_or()?;
    if parser.pos != parser.tokens.len() {
        return Err(FoundryError::BadRequest(
            "unexpected trailing tokens in condition".into(),
        ));
    }
    Ok(Some(root))
}

/// Validates Foundry v1 condition syntax without evaluating it against runtime data.
pub fn validate_condition(cond: &str) -> Result<()> {
    let _ = parse_condition(cond)?;
    Ok(())
}

/// Evaluates a Foundry v1 condition expression against a workflow context JSON object.
pub fn evaluate_condition(cond: &str, ctx: &Value) -> Result<bool> {
    match parse_condition(cond)? {
        None => Ok(true),
        Some(root) => eval_bool(&root, ctx),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn condition_grammar() {
        let ctx = json!({
            "steps": {
                "validate": { "output": { "valid": true, "score": 92, "tier": "gold" } }
            }
        });
        assert!(evaluate_condition("$.steps.validate.output.valid == true", &ctx).unwrap());
        assert!(
            evaluate_condition(
                "($.steps.validate.output.score >= 90 && $.steps.validate.output.tier == 'gold') || false",
                &ctx
            )
            .unwrap()
        );
        assert!(!evaluate_condition("$.steps.validate.output.score < 50", &ctx).unwrap());
        assert!(evaluate_condition("$.steps.missing.output == null", &ctx).unwrap());
    }

    #[test]
    fn condition_path_validation_and_exact_numeric_comparisons() {
        // #69 reject invalid path syntax
        assert!(validate_condition("$.input. == 1").is_err());
        assert!(validate_condition("$.a..b == 1").is_err());
        assert!(validate_condition("$foo == 1").is_err());
        // #70 unsigned u64 literal above i64::MAX stays exact
        let ctx = json!({ "big": 18446744073709551615u64, "prev": 18446744073709551614u64 });
        assert!(evaluate_condition("$.big == 18446744073709551615", &ctx).unwrap());
        assert!(evaluate_condition("$.prev != 18446744073709551615", &ctx).unwrap());
        // #71 mixed int/float comparison avoids f64 rounding
        let ctx2 = json!({ "n": 9007199254740993i64 });
        assert!(evaluate_condition("$.n > 9007199254740992.0", &ctx2).unwrap());
        assert!(evaluate_condition("$.n != 9007199254740992.0", &ctx2).unwrap());
    }

    #[test]
    fn empty_condition_is_true_and_literals_compare() {
        let ctx = json!({"a": -3, "s": "x\ny", "f": 2.5, "flag": true});
        assert!(evaluate_condition("", &ctx).unwrap());
        assert!(evaluate_condition("   ", &ctx).unwrap());
        assert!(evaluate_condition("$.a < -2", &ctx).unwrap());
        assert!(evaluate_condition("$.a <= -3", &ctx).unwrap());
        assert!(!evaluate_condition("$.a >= 0", &ctx).unwrap());
        assert!(evaluate_condition("$.f == 2.5", &ctx).unwrap());
        assert!(evaluate_condition("$.s == 'x\\ny'", &ctx).unwrap());
        assert!(evaluate_condition("$.s != \"other\"", &ctx).unwrap());
        assert!(evaluate_condition("$.flag == true", &ctx).unwrap());
        assert!(evaluate_condition("true", &ctx).unwrap());
        assert!(!evaluate_condition("false", &ctx).unwrap());
        assert!(evaluate_condition("$ == $.a || true", &ctx).unwrap());
        assert!(validate_condition("$.a == 1 && ($.s == 'x\\ny' || $.f > 1.0)").is_ok());
    }

    #[test]
    fn malformed_conditions_are_rejected() {
        for bad in [
            "$.a ==",
            "&& true",
            "true ||",
            "($.a == 1",
            "$.a == 1)",
            "$.a == 'unterminated",
            "$.a == 'trailing-escape\\",
            "$.a === 1",
            "$.a == @",
            "$.a == someIdentifier",
            "$.a == 99999999999999999999999",
            "$.a == 1.2.3",
        ] {
            assert!(validate_condition(bad).is_err(), "accepted {bad:?}");
            assert!(
                evaluate_condition(bad, &json!({})).is_err(),
                "evaluated {bad:?}"
            );
        }
        // Token and nesting limits.
        let many_tokens = "true ".repeat(300);
        assert!(validate_condition(&many_tokens).is_err());
        let deep = format!("{}true{}", "(".repeat(40), ")".repeat(40));
        assert!(validate_condition(&deep).is_err());
    }

    #[test]
    fn resolve_jsonpath_edges() {
        let ctx = json!({"a": {"b": [1, 2]}});
        assert_eq!(resolve_jsonpath("$", &ctx), Some(&ctx));
        assert_eq!(resolve_jsonpath("$.a.b", &ctx), Some(&json!([1, 2])));
        assert_eq!(resolve_jsonpath(" $.a ", &ctx), Some(&json!({"b": [1, 2]})));
        assert_eq!(resolve_jsonpath("$.a.missing", &ctx), None);
        assert_eq!(resolve_jsonpath("$.a.b.c", &ctx), None);
        assert_eq!(resolve_jsonpath("a.b", &ctx), None);
        assert_eq!(resolve_jsonpath("$.", &ctx), None);
        assert_eq!(resolve_jsonpath("$.a..b", &ctx), None);
        assert_eq!(resolve_jsonpath("$.a.", &ctx), None);
    }
}
