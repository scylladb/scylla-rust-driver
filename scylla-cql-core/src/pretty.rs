use std::fmt::{Display, LowerHex, UpperHex, Write as _};

pub(crate) struct HexBytes<'a>(pub(crate) &'a [u8]);

impl LowerHex for HexBytes<'_> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        for b in self.0 {
            write!(f, "{b:02x}")?;
        }
        Ok(())
    }
}

impl UpperHex for HexBytes<'_> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        for b in self.0 {
            write!(f, "{b:02X}")?;
        }
        Ok(())
    }
}

pub(crate) struct CqlStringLiteralDisplayer<'a>(pub(crate) &'a str);

impl Display for CqlStringLiteralDisplayer<'_> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        // CQL string literals use single quotes.
        write_quoted(f, self.0, '\'')
    }
}

/// Displays a name as a CQL identifier: bare if CQL reads it back as the same
/// name, quoted otherwise.
pub(crate) struct CqlIdentifierDisplayer<'a>(pub(crate) &'a str);

impl Display for CqlIdentifierDisplayer<'_> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let name = self.0;
        // CQL folds a bare identifier to lowercase and allows only letters, digits
        // and underscores in it. Keywords are quoted too, unreserved ones included,
        // as some of them can't be bare everywhere, e.g. a UDT named `int`.
        let mut chars = name.chars();
        let is_bare = chars.next().is_some_and(|c| c.is_ascii_lowercase())
            && chars.all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || c == '_')
            && !CQL_KEYWORDS.contains(&name);
        if is_bare {
            f.write_str(name)
        } else {
            write_quoted(f, name, '"')
        }
    }
}

/// Keywords of the CQL grammars of ScyllaDB (`cql3/Cql.g`) and Cassandra
/// (`src/antlr/Lexer.g`), reserved and unreserved, and other words that CQL
/// doesn't read as a bare identifier. Nothing keeps it in sync with the
/// servers: a word missing here makes such a name print bare.
const CQL_KEYWORDS: &[&str] = &[
    "access",
    "add",
    "aggregate",
    "aggregates",
    "all",
    "allow",
    "alter",
    "and",
    "ann",
    "apply",
    "as",
    "asc",
    "ascii",
    "attach",
    "attached",
    "authorize",
    "batch",
    "begin",
    "between",
    "bigint",
    "blob",
    "boolean",
    "by",
    "bypass",
    "cache",
    "called",
    "cast",
    "check",
    "cidrs",
    "cluster",
    "clustering",
    "column",
    "columnfamilies",
    "columnfamily",
    "comment",
    "comments",
    "commit",
    "compact",
    "concurrency",
    "contains",
    "count",
    "counter",
    "create",
    "custom",
    "datacenter",
    "datacenters",
    "date",
    "decimal",
    "default",
    "delete",
    "desc",
    "describe",
    "detach",
    "distinct",
    "double",
    "drop",
    "duration",
    "effective",
    "else",
    "empty",
    "end",
    "entries",
    "execute",
    "exists",
    "field",
    "filtering",
    "finalfunc",
    "float",
    "for",
    "from",
    "frozen",
    "full",
    "function",
    "functions",
    "generated",
    "grant",
    "group",
    "hashed",
    "identity",
    "if",
    "in",
    "index",
    "indexes",
    "inet",
    "infinity",
    "initcond",
    "input",
    "insert",
    "int",
    "internals",
    "into",
    "is",
    "json",
    "key",
    "keys",
    "keyspace",
    "keyspaces",
    "label",
    "labels",
    "language",
    "large_data_guardrails",
    "let",
    "level",
    "levels",
    "like",
    "limit",
    "list",
    "login",
    "map",
    "masked",
    "materialized",
    "maxwritetime",
    "mbean",
    "mbeans",
    "modify",
    "mutation_fragments",
    "nan",
    "node",
    "nologin",
    "norecursive",
    "nosuperuser",
    "not",
    "null",
    "object",
    "of",
    "on",
    "only",
    "options",
    "or",
    "order",
    "partition",
    "password",
    "passwords",
    "pattern_search_indexing",
    "per",
    "permission",
    "permissions",
    "primary",
    "prune",
    "rack",
    "reducefunc",
    "rename",
    "replace",
    "returns",
    "revoke",
    "role",
    "roles",
    "schema",
    "scylla_clustering_bound",
    "scylla_counter_shard_list",
    "scylla_timeuuid_list_index",
    "security",
    "select",
    "select_masked",
    "service",
    "service_level",
    "service_levels",
    "set",
    "sfunc",
    "shares",
    "smallint",
    "static",
    "storage",
    "stype",
    "superuser",
    "superusers",
    "table",
    "tables",
    "text",
    "text_search_indexing",
    "then",
    "time",
    "timeout",
    "timestamp",
    "timeuuid",
    "tinyint",
    "to",
    "token",
    "transaction",
    "trigger",
    "truncate",
    "ttl",
    "tuple",
    "type",
    "types",
    "unlogged",
    "unmask",
    "unset",
    "update",
    "use",
    "user",
    "users",
    "using",
    "uuid",
    "values",
    "varchar",
    "varint",
    "vector",
    "vector_search_indexing",
    "view",
    "where",
    "with",
    "writetime",
    // Boolean literals.
    "true",
    "false",
    // Type names that both grammars reserve.
    "byte",
    "complex",
    "enum",
    "interval",
    "macaddr",
    "bitstring",
];

/// Writes `s` between `quote`s. The only character that needs escaping is
/// `quote` itself, and escaping is done by repeating it.
fn write_quoted(f: &mut std::fmt::Formatter<'_>, s: &str, quote: char) -> std::fmt::Result {
    f.write_char(quote)?;
    for (i, part) in s.split(quote).enumerate() {
        if i > 0 {
            f.write_char(quote)?;
            f.write_char(quote)?;
        }
        f.write_str(part)?;
    }
    f.write_char(quote)
}

pub(crate) struct PairDisplayer<K, V>(pub(crate) K, pub(crate) V);

impl<K, V> Display for PairDisplayer<K, V>
where
    K: Display,
    V: Display,
{
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}:{}", self.0, self.1)
    }
}

pub(crate) struct MaybeNullDisplayer<T>(pub(crate) Option<T>);

impl<T> Display for MaybeNullDisplayer<T>
where
    T: Display,
{
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match &self.0 {
            None => write!(f, "null")?,
            Some(v) => write!(f, "{v}")?,
        }
        Ok(())
    }
}
