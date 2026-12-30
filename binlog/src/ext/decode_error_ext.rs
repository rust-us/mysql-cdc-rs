use common::err::decode_error::ReError;
use sqlparser::parser::ParserError;

pub fn decode_error_from(value: ParserError) -> ReError {
    ReError::ASTParserError(value.to_string())
}
