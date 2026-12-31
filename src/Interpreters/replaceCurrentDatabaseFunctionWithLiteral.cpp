#include <Interpreters/replaceCurrentDatabaseFunctionWithLiteral.h>

#include <Parsers/ASTFunction.h>
#include <Parsers/ASTLiteral.h>
#include <Poco/String.h>


namespace DB
{

namespace
{

/// The aliases are registered in `FunctionFactory` as case-insensitive.
bool isCurrentDatabaseFunction(const ASTFunction & function)
{
    if (function.arguments && !function.arguments->children.empty())
        return false;

    if (function.name == "currentDatabase")
        return true;

    const String lowered_name = Poco::toLower(function.name);
    return lowered_name == "database" || lowered_name == "schema" || lowered_name == "current_database";
}

/// `parent`, if given, is the node holding `ast`: the pointer it may keep to the old node besides `children` is updated too.
void replaceCurrentDatabaseFunctionWithLiteralImpl(ASTPtr & ast, IAST * parent, const String & database_name)
{
    if (const auto * function = ast->as<ASTFunction>(); function && isCurrentDatabaseFunction(*function))
    {
        ASTPtr old_ast = ast;
        ast = make_intrusive<ASTLiteral>(database_name);
        if (parent)
            parent->updatePointerToChild(old_ast.get(), ast);
        return;
    }

    for (auto & child : ast->children)
        replaceCurrentDatabaseFunctionWithLiteralImpl(child, ast.get(), database_name);
}

}

void replaceCurrentDatabaseFunctionWithLiteral(ASTPtr & ast, const String & database_name)
{
    replaceCurrentDatabaseFunctionWithLiteralImpl(ast, /* parent = */ nullptr, database_name);
}

}
