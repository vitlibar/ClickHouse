#include <Interpreters/AddDefaultDatabaseVisitor.h>

#include <Interpreters/replaceCurrentDatabaseFunctionWithLiteral.h>
#include <Interpreters/tryGetTableNameFromIdentifierOrLiteral.h>
#include <Parsers/ASTFunction.h>
#include <Parsers/ASTLiteral.h>
#include <base/defines.h>

#include <string_view>
#include <unordered_set>


namespace DB
{

namespace
{

/// Adds `database_name` to a call of `merge` without the database argument, and evaluates `currentDatabase()` given as the database.
void addDefaultDatabaseToMergeTableFunctionArguments(ASTs & args, const String & database_name)
{
    /// The arguments are `tables_regexp` or `database, tables_regexp`.
    const bool has_database_argument = args.size() == 2;

    /// merge(currentDatabase(), 'tables_regexp') -> merge('database_name', 'tables_regexp'),
    /// because `currentDatabase` would be evaluated too late, in a context where the current database can be different.
    /// The database argument can be an arbitrary constant expression, e.g. `merge(concat(currentDatabase(), ''), 'tables_regexp')`,
    /// so `currentDatabase()` is substituted everywhere in the first argument, not only when it is the whole argument.
    if (has_database_argument)
    {
        replaceCurrentDatabaseFunctionWithLiteral(args[0], database_name);
        return;
    }

    /// merge('tables_regexp') -> merge('database_name', 'tables_regexp').
    /// Another count is an error the table function reports.
    if (args.size() != 1)
        return;

    args.insert(args.begin(), make_intrusive<ASTLiteral>(database_name));
}

/// The table functions over a TimeSeries table of this server, with their aliases.
bool isTimeSeriesTableFunction(std::string_view function_name)
{
    static const std::unordered_set<std::string_view> names
        = {"timeSeriesSelector", "prometheusQuery", "prometheusQueryRange", "timeSeriesFindMetricFamilies", "timeSeriesSamples",
           "timeSeriesData", "timeSeriesTags", "timeSeriesTimeRanges", "timeSeriesMetricFamilies", "timeSeriesMetrics"};
    return names.contains(function_name);
}

/// Adds `database_name` to a call of a TimeSeries table function (see `isTimeSeriesTableFunction`) that names its table without
/// a database, and evaluates `currentDatabase()` given as the database, so that the call means the same table under another
/// current database. A table in `temporary_table_names` is left as written: a temporary table is found by the bare name.
void addDefaultDatabaseToTimeSeriesTableFunctionArguments(
    std::string_view function_name, ASTs & args, const String & database_name, const std::set<String> & temporary_table_names)
{
    chassert(isTimeSeriesTableFunction(function_name));

    /// The positional arguments are `[database, ] table` followed by `selector` for `timeSeriesSelector` and by `query` for
    /// `prometheusQuery` and its alias `prometheusQueryRange`, and `[database, ] table` alone for the other functions;
    /// the named arguments follow them.
    const size_t num_positional_args_without_database
        = (function_name == "timeSeriesSelector" || function_name == "prometheusQuery" || function_name == "prometheusQueryRange") ? 2 : 1;

    /// The database is given if the argument after the positional ones of a call without it exists and is positional.
    const size_t database_index = num_positional_args_without_database;
    const bool has_database_argument = (args.size() > database_index) && !tryGetNamedArgument(args, database_index);

    /// f(currentDatabase(), table, ...) -> f('database_name', table, ...), as for `merge`: `currentDatabase()` would be evaluated
    /// too late, under another current database.
    if (has_database_argument)
    {
        replaceCurrentDatabaseFunctionWithLiteral(args[0], database_name);
        return;
    }

    /// f(table, ...) -> f('database_name', table, ...). Fewer arguments are an error the table function reports.
    if (args.size() < num_positional_args_without_database)
        return;

    auto table_name = tryGetTableNameFromIdentifierOrLiteral(args[0]);
    if (!table_name || !table_name->database.empty() || temporary_table_names.contains(table_name->table))
        return;

    args.insert(args.begin(), make_intrusive<ASTLiteral>(database_name));
}

}

void AddDefaultDatabaseVisitor::visitTableFunction(IAST & table_function) const
{
    if (database_name.empty())
        return;

    auto * function = table_function.as<ASTFunction>();
    if (!function || !function->arguments)
        return;

    auto & arguments = function->arguments->children;

    if (function->name == "merge")
        addDefaultDatabaseToMergeTableFunctionArguments(arguments, database_name);
    else if (isTimeSeriesTableFunction(function->name))
        addDefaultDatabaseToTimeSeriesTableFunctionArguments(function->name, arguments, database_name, external_tables);

    /// A table function can be an argument of another table function, e.g. `remote('127.0.0.1', merge('tables_regexp'))`.
    for (auto & argument : arguments)
        visitTableFunction(*argument);
}

}
