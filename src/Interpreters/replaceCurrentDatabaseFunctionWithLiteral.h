#pragma once

#include <Parsers/IAST_fwd.h>
#include <base/types.h>

namespace DB
{

/// Replaces `currentDatabase()`, also written `DATABASE()`, `SCHEMA()` or `current_database()`, with the literal `database_name`
/// in `ast` and everywhere below it. Only `ast` is updated, so the node holding it must keep no other pointer to it:
/// an element of an `ASTExpressionList` or a root is fine, the `WHERE` of an `ASTSelectQuery` is not.
void replaceCurrentDatabaseFunctionWithLiteral(ASTPtr & ast, const String & database_name);

}
