//! Compute step for mathematical expression evaluation
//!
//! Evaluates expressions using field values from the message payload.
//! The result is stored in a specified output field.
//!
//! # Expression Syntax
//!
//! Expressions support:
//! - Basic arithmetic: `+`, `-`, `*`, `/`
//! - Comparison: `==`, `!=`, `<`, `<=`, `>`, `>=`
//! - Logical: `&&` (AND), `||` (OR), `!` (NOT)
//! - Parentheses for grouping: `(a + b) * c`
//! - Field references via JSONPath: `$.price`, `$.data.value`
//! - Literal numbers: `100`, `3.14`
//! - Literal booleans: `true`, `false`
//!
//! # Example
//!
//! ```yaml
//! - type: compute
//!   config:
//!     expression: "$.eth_price / $.btc_price"
//!     output: "$.eth_btc_ratio"
//! ```
//!
//! ```yaml
//! - type: compute
//!   config:
//!     expression: "$.value > 1000 || $.is_urgent"
//!     output: "$.alert"
//! ```

use serde::{Deserialize, Serialize};
use serde_json::Value;

use crate::common::message::Message;
use crate::error::{Error, Result};
use crate::transform::json_path::CompiledPath;
use crate::transform::step::Step;

/// Compute step configuration
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ComputeStepConfig {
    /// Mathematical expression to evaluate
    /// Supports: +, -, *, /, ==, !=, <, >, <=, >=, &&, ||, !, parentheses, JSONPath references ($.field), numbers, booleans
    pub expression: String,
    /// JSONPath output location for the result
    pub output: String,
    /// Optional: round result to specified decimal places (only for numeric results)
    #[serde(default)]
    pub precision: Option<u32>,
}

/// Token types for expression parsing
#[derive(Debug, Clone, PartialEq)]
enum Token {
    Number(f64),
    Boolean(bool),
    JsonPath(String),
    Plus,
    Minus,
    Multiply,
    Divide,
    Eq,  // ==
    Ne,  // !=
    Lt,  // <
    Le,  // <=
    Gt,  // >
    Ge,  // >=
    And, // &&
    Or,  // ||
    Not, // !
    LParen,
    RParen,
}

/// Compiled expression node for evaluation
#[derive(Debug, Clone)]
enum ExprNode {
    /// Literal number
    Number(f64),
    /// Literal boolean
    Boolean(bool),
    /// JSONPath reference (compiled)
    Field(CompiledPath),
    /// Binary operation
    BinaryOp {
        left: Box<ExprNode>,
        op: BinaryOp,
        right: Box<ExprNode>,
    },
    /// Unary operation
    UnaryOp { op: UnaryOp, operand: Box<ExprNode> },
}

#[derive(Debug, Clone, Copy, PartialEq)]
enum BinaryOp {
    Add,
    Subtract,
    Multiply,
    Divide,
    Eq,
    Ne,
    Lt,
    Le,
    Gt,
    Ge,
    And,
    Or,
}

#[derive(Debug, Clone, Copy, PartialEq)]
enum UnaryOp {
    Negate, // -
    Not,    // !
}

/// Tokenize expression string into tokens
fn tokenize(expr: &str) -> Result<Vec<Token>> {
    let mut tokens = Vec::new();
    let mut chars = expr.chars().peekable();

    while let Some(&ch) = chars.peek() {
        match ch {
            ' ' | '\t' | '\n' | '\r' => {
                chars.next();
            }
            '+' => {
                tokens.push(Token::Plus);
                chars.next();
            }
            '-' => {
                tokens.push(Token::Minus);
                chars.next();
            }
            '*' => {
                tokens.push(Token::Multiply);
                chars.next();
            }
            '/' => {
                tokens.push(Token::Divide);
                chars.next();
            }
            '(' => {
                tokens.push(Token::LParen);
                chars.next();
            }
            ')' => {
                tokens.push(Token::RParen);
                chars.next();
            }
            '=' => {
                chars.next();
                if let Some('=') = chars.peek() {
                    tokens.push(Token::Eq);
                    chars.next();
                } else {
                    return Err(Error::config("Unexpected character '=', expected '=='"));
                }
            }
            '!' => {
                chars.next();
                if let Some('=') = chars.peek() {
                    tokens.push(Token::Ne);
                    chars.next();
                } else {
                    tokens.push(Token::Not);
                }
            }
            '<' => {
                chars.next();
                if let Some('=') = chars.peek() {
                    tokens.push(Token::Le);
                    chars.next();
                } else {
                    tokens.push(Token::Lt);
                }
            }
            '>' => {
                chars.next();
                if let Some('=') = chars.peek() {
                    tokens.push(Token::Ge);
                    chars.next();
                } else {
                    tokens.push(Token::Gt);
                }
            }
            '&' => {
                chars.next();
                if let Some('&') = chars.peek() {
                    tokens.push(Token::And);
                    chars.next();
                } else {
                    return Err(Error::config("Unexpected character '&', expected '&&'"));
                }
            }
            '|' => {
                chars.next();
                if let Some('|') = chars.peek() {
                    tokens.push(Token::Or);
                    chars.next();
                } else {
                    return Err(Error::config("Unexpected character '|', expected '||'"));
                }
            }
            '$' => {
                // JSONPath reference
                let mut path = String::new();
                while let Some(&c) = chars.peek() {
                    if c.is_alphanumeric()
                        || c == '$'
                        || c == '.'
                        || c == '_'
                        || c == '['
                        || c == ']'
                        || c == '\''
                        || c == '"'
                        || c == ':'
                        || c == '-'
                    {
                        path.push(c);
                        chars.next();
                    } else {
                        break;
                    }
                }
                if path.is_empty() {
                    return Err(Error::config("Empty JSONPath reference in expression"));
                }
                tokens.push(Token::JsonPath(path));
            }
            'a'..='z' | 'A'..='Z' => {
                // Potential boolean literal
                let mut ident = String::new();
                while let Some(&c) = chars.peek() {
                    if c.is_alphabetic() {
                        ident.push(c);
                        chars.next();
                    } else {
                        break;
                    }
                }
                match ident.as_str() {
                    "true" => tokens.push(Token::Boolean(true)),
                    "false" => tokens.push(Token::Boolean(false)),
                    _ => return Err(Error::config(format!("Unknown identifier: {}", ident))),
                }
            }
            '0'..='9' | '.' => {
                // Number literal
                let mut num_str = String::new();
                let mut has_dot = false;
                while let Some(&c) = chars.peek() {
                    if c.is_ascii_digit() {
                        num_str.push(c);
                        chars.next();
                    } else if c == '.' && !has_dot {
                        has_dot = true;
                        num_str.push(c);
                        chars.next();
                    } else {
                        break;
                    }
                }
                let num: f64 = num_str.parse().map_err(|_| {
                    Error::config(format!("Invalid number in expression: {}", num_str))
                })?;
                tokens.push(Token::Number(num));
            }
            _ => {
                return Err(Error::config(format!(
                    "Unexpected character in expression: '{}'",
                    ch
                )));
            }
        }
    }

    Ok(tokens)
}

/// Recursive descent parser for expressions
struct ExprParser {
    tokens: Vec<Token>,
    pos: usize,
}

impl ExprParser {
    fn new(tokens: Vec<Token>) -> Self {
        Self { tokens, pos: 0 }
    }

    fn peek(&self) -> Option<&Token> {
        self.tokens.get(self.pos)
    }

    fn advance(&mut self) -> Option<&Token> {
        let token = self.tokens.get(self.pos);
        if token.is_some() {
            self.pos += 1;
        }
        token
    }

    /// Parse expression: handles || (lowest precedence)
    fn parse_expr(&mut self) -> Result<ExprNode> {
        let mut left = self.parse_and()?;

        while let Some(Token::Or) = self.peek() {
            self.advance();
            let right = self.parse_and()?;
            left = ExprNode::BinaryOp {
                left: Box::new(left),
                op: BinaryOp::Or,
                right: Box::new(right),
            };
        }

        Ok(left)
    }

    /// Parse AND: handles &&
    fn parse_and(&mut self) -> Result<ExprNode> {
        let mut left = self.parse_comparison()?;

        while let Some(Token::And) = self.peek() {
            self.advance();
            let right = self.parse_comparison()?;
            left = ExprNode::BinaryOp {
                left: Box::new(left),
                op: BinaryOp::And,
                right: Box::new(right),
            };
        }

        Ok(left)
    }

    /// Parse Comparison: handles ==, !=, <, <=, >, >=
    fn parse_comparison(&mut self) -> Result<ExprNode> {
        let mut left = self.parse_sum()?;

        loop {
            let op = match self.peek() {
                Some(Token::Eq) => BinaryOp::Eq,
                Some(Token::Ne) => BinaryOp::Ne,
                Some(Token::Lt) => BinaryOp::Lt,
                Some(Token::Le) => BinaryOp::Le,
                Some(Token::Gt) => BinaryOp::Gt,
                Some(Token::Ge) => BinaryOp::Ge,
                _ => break,
            };

            self.advance();
            let right = self.parse_sum()?;
            left = ExprNode::BinaryOp {
                left: Box::new(left),
                op,
                right: Box::new(right),
            };
        }

        Ok(left)
    }

    /// Parse Sum: handles +, -
    fn parse_sum(&mut self) -> Result<ExprNode> {
        let mut left = self.parse_term()?;

        loop {
            let op = match self.peek() {
                Some(Token::Plus) => BinaryOp::Add,
                Some(Token::Minus) => BinaryOp::Subtract,
                _ => break,
            };

            self.advance();
            let right = self.parse_term()?;
            left = ExprNode::BinaryOp {
                left: Box::new(left),
                op,
                right: Box::new(right),
            };
        }

        Ok(left)
    }

    /// Parse Term: handles *, /
    fn parse_term(&mut self) -> Result<ExprNode> {
        let mut left = self.parse_unary()?;

        loop {
            let op = match self.peek() {
                Some(Token::Multiply) => BinaryOp::Multiply,
                Some(Token::Divide) => BinaryOp::Divide,
                _ => break,
            };

            self.advance();
            let right = self.parse_unary()?;
            left = ExprNode::BinaryOp {
                left: Box::new(left),
                op,
                right: Box::new(right),
            };
        }

        Ok(left)
    }

    /// Parse Unary: handles -, !
    fn parse_unary(&mut self) -> Result<ExprNode> {
        if let Some(token) = self.peek() {
            match token {
                Token::Minus => {
                    self.advance();
                    let operand = self.parse_unary()?;
                    return Ok(ExprNode::UnaryOp {
                        op: UnaryOp::Negate,
                        operand: Box::new(operand),
                    });
                }
                Token::Not => {
                    self.advance();
                    let operand = self.parse_unary()?;
                    return Ok(ExprNode::UnaryOp {
                        op: UnaryOp::Not,
                        operand: Box::new(operand),
                    });
                }
                _ => {}
            }
        }
        self.parse_primary()
    }

    /// Parse primary: numbers, booleans, JSONPath references, parenthesized expressions
    fn parse_primary(&mut self) -> Result<ExprNode> {
        match self.advance() {
            Some(Token::Number(n)) => Ok(ExprNode::Number(*n)),
            Some(Token::Boolean(b)) => Ok(ExprNode::Boolean(*b)),
            Some(Token::JsonPath(path)) => {
                let compiled = CompiledPath::compile(path)?;
                Ok(ExprNode::Field(compiled))
            }
            Some(Token::LParen) => {
                let expr = self.parse_expr()?;
                match self.advance() {
                    Some(Token::RParen) => Ok(expr),
                    _ => Err(Error::config("Missing closing parenthesis in expression")),
                }
            }
            Some(token) => Err(Error::config(format!(
                "Unexpected token in expression: {:?}",
                token
            ))),
            None => Err(Error::config("Unexpected end of expression")),
        }
    }
}

impl ExprNode {
    /// Evaluate the expression against a payload
    fn evaluate(&self, payload: &Value) -> Result<Value> {
        match self {
            ExprNode::Number(n) => Ok(Value::Number(serde_json::Number::from_f64(*n).unwrap())),
            ExprNode::Boolean(b) => Ok(Value::Bool(*b)),
            ExprNode::Field(path) => {
                let value = path
                    .extract(payload)
                    .ok_or_else(|| Error::transform(format!("Field not found: {}", path)))?;
                // If it's a string, try to parse it as number but keep it as string if fails (for equality checks maybe?)
                // Actually existing behavior was strict on numbers for math.
                // For flexibility, let's keep it as is from the extraction.
                // But for math ops, we'll cast.
                Ok(value.clone())
            }
            ExprNode::UnaryOp { op, operand } => {
                let val = operand.evaluate(payload)?;
                match op {
                    UnaryOp::Negate => {
                        let num = as_f64(&val)?;
                        Ok(json_num(-num))
                    }
                    UnaryOp::Not => {
                        let b = as_bool(&val)?;
                        Ok(Value::Bool(!b))
                    }
                }
            }
            ExprNode::BinaryOp { left, op, right } => {
                let l_val = left.evaluate(payload)?;
                let r_val = right.evaluate(payload)?;

                match op {
                    // Arithmetic
                    BinaryOp::Add => Ok(json_num(as_f64(&l_val)? + as_f64(&r_val)?)),
                    BinaryOp::Subtract => Ok(json_num(as_f64(&l_val)? - as_f64(&r_val)?)),
                    BinaryOp::Multiply => Ok(json_num(as_f64(&l_val)? * as_f64(&r_val)?)),
                    BinaryOp::Divide => {
                        let r = as_f64(&r_val)?;
                        if r == 0.0 {
                            Err(Error::transform("Division by zero"))
                        } else {
                            Ok(json_num(as_f64(&l_val)? / r))
                        }
                    }
                    // Comparison
                    BinaryOp::Eq => Ok(Value::Bool(l_val == r_val)),
                    BinaryOp::Ne => Ok(Value::Bool(l_val != r_val)),
                    BinaryOp::Lt => Ok(Value::Bool(as_f64(&l_val)? < as_f64(&r_val)?)),
                    BinaryOp::Le => Ok(Value::Bool(as_f64(&l_val)? <= as_f64(&r_val)?)),
                    BinaryOp::Gt => Ok(Value::Bool(as_f64(&l_val)? > as_f64(&r_val)?)),
                    BinaryOp::Ge => Ok(Value::Bool(as_f64(&l_val)? >= as_f64(&r_val)?)),
                    // Logical
                    BinaryOp::And => Ok(Value::Bool(as_bool(&l_val)? && as_bool(&r_val)?)),
                    BinaryOp::Or => Ok(Value::Bool(as_bool(&l_val)? || as_bool(&r_val)?)),
                }
            }
        }
    }
}

fn as_f64(v: &Value) -> Result<f64> {
    match v {
        Value::Number(n) => n.as_f64().ok_or_else(|| Error::transform("Invalid number")),
        Value::String(s) => s
            .parse::<f64>()
            .map_err(|_| Error::transform(format!("Cannot parse string as number: {}", s))),
        _ => Err(Error::transform(format!("Expected number, got {:?}", v))),
    }
}

fn as_bool(v: &Value) -> Result<bool> {
    match v {
        Value::Bool(b) => Ok(*b),
        _ => Err(Error::transform(format!("Expected boolean, got {:?}", v))),
    }
}

fn json_num(n: f64) -> Value {
    serde_json::Number::from_f64(n)
        .map(Value::Number)
        .unwrap_or_else(|| {
            // NaN or Infinity cannot be represented in JSON
            tracing::warn!(value = %n, "Compute expression produced NaN or Infinity, using null");
            Value::Null
        })
}

/// Compute step that evaluates mathematical expressions
pub struct ComputeStep {
    /// Compiled expression tree
    expr: ExprNode,
    /// Compiled output path
    output: CompiledPath,
    /// Optional precision for rounding
    precision: Option<u32>,
}

impl ComputeStep {
    /// Create a new compute step from configuration
    pub fn new(config: ComputeStepConfig) -> Result<Self> {
        // Tokenize and parse expression
        let tokens = tokenize(&config.expression)?;
        if tokens.is_empty() {
            return Err(Error::config("Empty expression"));
        }

        let mut parser = ExprParser::new(tokens);
        let expr = parser.parse_expr()?;

        // Check for unconsumed tokens
        if parser.peek().is_some() {
            return Err(Error::config(format!(
                "Unexpected tokens after expression: {:?}",
                parser.peek()
            )));
        }

        // Compile output path
        let output = CompiledPath::compile(&config.output)?;

        Ok(Self {
            expr,
            output,
            precision: config.precision,
        })
    }
}

impl Step for ComputeStep {
    fn step_type(&self) -> &'static str {
        "compute"
    }

    fn process(&self, mut msg: Message) -> Result<Option<Message>> {
        let result_val = self.expr.evaluate(&msg.payload)?;

        // Apply precision if it's a number and precision is specified
        let final_val = if let (Some(precision), Value::Number(n)) = (self.precision, &result_val) {
            if let Some(f) = n.as_f64() {
                let factor = 10_f64.powi(precision as i32);
                let rounded = (f * factor).round() / factor;
                json_num(rounded)
            } else {
                result_val
            }
        } else {
            result_val
        };

        self.output.set(&mut msg.payload, final_val.clone());

        tracing::debug!(
            output = %self.output,
            result_kind = %value_kind(&final_val),
            "Compute step evaluated expression"
        );

        Ok(Some(msg))
    }
}

fn value_kind(value: &Value) -> &'static str {
    match value {
        Value::Null => "null",
        Value::Bool(_) => "bool",
        Value::Number(_) => "number",
        Value::String(_) => "string",
        Value::Array(_) => "array",
        Value::Object(_) => "object",
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn make_msg(payload: Value) -> Message {
        Message::new("test", payload)
    }

    #[test]
    fn test_compute_simple_division() {
        let config = ComputeStepConfig {
            expression: "$.eth / $.btc".into(),
            output: "$.ratio".into(),
            precision: Some(6),
        };
        let step = ComputeStep::new(config).unwrap();

        let msg = make_msg(json!({
            "eth": 3000.0,
            "btc": 100000.0
        }));
        let result = step.process(msg).unwrap().unwrap();

        assert_eq!(result.payload["ratio"], 0.03);
    }

    #[test]
    fn test_compute_comparison_operators() {
        let cases = vec![
            ("10 > 5", true),
            ("10 >= 10", true),
            ("10 < 20", true),
            ("10 <= 10", true),
            ("10 == 10", true),
            ("10 != 5", true),
            ("10 > 20", false),
            ("10 < 5", false),
            ("10 == 11", false),
            ("10 != 10", false),
        ];

        for (expr, expected) in cases {
            let config = ComputeStepConfig {
                expression: expr.into(),
                output: "$.result".into(),
                precision: None,
            };
            let step = ComputeStep::new(config).unwrap();
            let msg = make_msg(json!({}));
            let result = step.process(msg).unwrap().unwrap();
            assert_eq!(result.payload["result"], expected, "Failed expr: {}", expr);
        }
    }

    #[test]
    fn test_compute_logical_operators() {
        let cases = vec![
            ("true && true", true),
            ("true && false", false),
            ("false && true", false),
            ("false && false", false),
            ("true || true", true),
            ("true || false", true),
            ("false || true", true),
            ("false || false", false),
            ("!true", false),
            ("!false", true),
        ];

        for (expr, expected) in cases {
            let config = ComputeStepConfig {
                expression: expr.into(),
                output: "$.result".into(),
                precision: None,
            };
            let step = ComputeStep::new(config).unwrap();
            let msg = make_msg(json!({}));
            let result = step.process(msg).unwrap().unwrap();
            assert_eq!(result.payload["result"], expected, "Failed expr: {}", expr);
        }
    }

    #[test]
    fn test_compute_operator_precedence() {
        // && has higher precedence than ||
        // true || false && false -> true || (false && false) -> true || false -> true
        // If || was higher: (true || false) && false -> true && false -> false
        let config = ComputeStepConfig {
            expression: "true || false && false".into(),
            output: "$.result".into(),
            precision: None,
        };
        let step = ComputeStep::new(config).unwrap();
        let result = step.process(make_msg(json!({}))).unwrap().unwrap();
        assert_eq!(result.payload["result"], true);

        // Comparison has higher precedence than &&
        // 1 < 2 && 3 > 2 -> true && true -> true
        let config = ComputeStepConfig {
            expression: "1 < 2 && 3 > 2".into(),
            output: "$.result".into(),
            precision: None,
        };
        let step = ComputeStep::new(config).unwrap();
        let result = step.process(make_msg(json!({}))).unwrap().unwrap();
        assert_eq!(result.payload["result"], true);

        // Arithmetic has higher precedence than Comparison
        // 1 + 1 == 2 -> 2 == 2 -> true
        let config = ComputeStepConfig {
            expression: "1 + 1 == 2".into(),
            output: "$.result".into(),
            precision: None,
        };
        let step = ComputeStep::new(config).unwrap();
        let result = step.process(make_msg(json!({}))).unwrap().unwrap();
        assert_eq!(result.payload["result"], true);
    }

    #[test]
    fn test_compute_nested_expressions() {
        let config = ComputeStepConfig {
            expression: "(($.a + $.b) > 10) && ($.c < 5 || $.d == true)".into(),
            output: "$.check".into(),
            precision: None,
        };
        let step = ComputeStep::new(config).unwrap();

        // Case 1: (5+6 > 10) && (4 < 5 || false) -> true && (true || false) -> true
        let msg = make_msg(json!({"a": 5, "b": 6, "c": 4, "d": false}));
        let result = step.process(msg).unwrap().unwrap();
        assert_eq!(result.payload["check"], true);

        // Case 2: (1+1 > 10) ... -> false && ... -> false
        let msg = make_msg(json!({"a": 1, "b": 1, "c": 4, "d": false}));
        let result = step.process(msg).unwrap().unwrap();
        assert_eq!(result.payload["check"], false);
    }

    #[test]
    fn test_compute_field_comparisons() {
        let config = ComputeStepConfig {
            expression: "$.value > $.threshold".into(),
            output: "$.alert".into(),
            precision: None,
        };
        let step = ComputeStep::new(config).unwrap();

        let msg = make_msg(json!({"value": 100, "threshold": 50}));
        let result = step.process(msg).unwrap().unwrap();
        assert_eq!(result.payload["alert"], true);

        let msg = make_msg(json!({"value": 40, "threshold": 50}));
        let result = step.process(msg).unwrap().unwrap();
        assert_eq!(result.payload["alert"], false);
    }

    #[test]
    fn test_compute_unary_not_precedence() {
        // !true && false -> false && false -> false
        // !(true && false) -> !false -> true
        let config = ComputeStepConfig {
            expression: "!true && false".into(), // binds tighter to true
            output: "$.res1".into(),
            precision: None,
        };
        let step = ComputeStep::new(config).unwrap();
        let result = step.process(make_msg(json!({}))).unwrap().unwrap();
        assert_eq!(result.payload["res1"], false);

        let config = ComputeStepConfig {
            expression: "!(true && false)".into(),
            output: "$.res2".into(),
            precision: None,
        };
        let step = ComputeStep::new(config).unwrap();
        let result = step.process(make_msg(json!({}))).unwrap().unwrap();
        assert_eq!(result.payload["res2"], true);
    }

    #[test]
    fn test_compute_tokenize_comparison() {
        let tokens = tokenize("$.a >= $.b").unwrap();
        assert!(matches!(tokens[1], Token::Ge));
        let tokens = tokenize("$.a == $.b").unwrap();
        assert!(matches!(tokens[1], Token::Eq));
        let tokens = tokenize("$.a != $.b").unwrap();
        assert!(matches!(tokens[1], Token::Ne));
    }

    #[test]
    fn test_compute_tokenize_fail_incomplete() {
        assert!(tokenize("$.a = $.b").is_err());
        assert!(tokenize("$.a & $.b").is_err());
        assert!(tokenize("$.a | $.b").is_err());
    }
}
