//! Is the writer role bound by row-level security? Checked at boot, on the writer's own
//! connection, before any mutation lane starts; and by `--diagnose`.
//!
//! Every principal's write runs as ONE role, the writer, with `zb.principal` set in its
//! transaction; the tenant policies (`zebridge_scope_writes_by_tenant`) are what keep one
//! tenant's writes out of another's rows. Four things switch them off without an error,
//! and the writes then land wherever the client says:
//!
//!   - the role is a superuser, or has BYPASSRLS: no policy applies to it, FORCE included;
//!   - it owns a tenant-scoped table it may write (or inherits the owner's rights), and the
//!     table is not FORCE ROW LEVEL SECURITY: owners are exempt;
//!   - row-level security is not enabled on such a table at all.
//!
//! `CREATE USER … NOBYPASSRLS` in init.write only runs when the role does not exist, so a
//! role created before, or altered after, is never re-checked there. The bridge refuses to
//! start instead: any power given to this role is given to every client at once.

const std = @import("std");
const c = @import("c_imports.zig").c;

const log = std.log.scoped(.writer_rls);

pub const Problem = enum {
    superuser,
    bypass_rls,
    owner_not_forced,
    rls_disabled,

    pub fn describe(self: Problem) []const u8 {
        return switch (self) {
            .superuser => "is a superuser: no row-level policy applies to it",
            .bypass_rls => "has BYPASSRLS: no row-level policy applies to it",
            .owner_not_forced => "owns this tenant-scoped table (or inherits its owner's rights) and the table is not FORCE ROW LEVEL SECURITY: owners are exempt from its policies",
            .rls_disabled => "may write this tenant-scoped table, whose row-level security is disabled: no policy applies",
        };
    }

    pub fn remedy(self: Problem) []const u8 {
        return switch (self) {
            .superuser => "ALTER ROLE <writer> NOSUPERUSER",
            .bypass_rls => "ALTER ROLE <writer> NOBYPASSRLS",
            .owner_not_forced => "ALTER TABLE <table> OWNER TO <administrator> (the writer must own nothing), or ALTER TABLE <table> FORCE ROW LEVEL SECURITY",
            .rls_disabled => "re-run SELECT zebridge_enable(...) for the table, which enables it, or ALTER TABLE <table> ENABLE ROW LEVEL SECURITY",
        };
    }
};

pub const RoleFacts = struct { superuser: bool, bypass_rls: bool };

/// A tenant-scoped table the role may INSERT, UPDATE or DELETE.
pub const TableFacts = struct { rls_enabled: bool, force_rls: bool, inherits_owner: bool };

/// The problems of the role itself, independent of any table.
pub fn roleProblems(r: RoleFacts) struct { ?Problem, ?Problem } {
    return .{ if (r.superuser) .superuser else null, if (r.bypass_rls) .bypass_rls else null };
}

/// The problem of one writable tenant-scoped table, if any. A disabled RLS hides the owner
/// question: neither the owner nor anybody else is filtered then.
pub fn tableProblem(t: TableFacts) ?Problem {
    if (!t.rls_enabled) return .rls_disabled;
    if (t.inherits_owner and !t.force_rls) return .owner_not_forced;
    return null;
}

/// `$1` names the role, or is empty for the connection's own `current_user`.
const role_sql =
    \\SELECT r.rolname, r.rolsuper, r.rolbypassrls FROM pg_roles r
    \\WHERE r.rolname = coalesce(nullif($1, ''), current_user)
;

/// The catalogue's tenant-scoped tables in `public` that the role may write.
const tables_sql =
    \\WITH me AS (SELECT coalesce(nullif($1, ''), current_user)::name AS r)
    \\SELECT cat.tbl, cl.relrowsecurity, cl.relforcerowsecurity, pg_has_role(me.r, cl.relowner, 'USAGE')
    \\FROM me, public.zebridge_catalogue cat
    \\JOIN pg_class cl ON cl.relname = cat.tbl AND cl.relnamespace = 'public'::regnamespace
    \\WHERE cat.tenant_col IS NOT NULL
    \\  AND (has_table_privilege(me.r, cl.oid, 'INSERT') OR has_table_privilege(me.r, cl.oid, 'UPDATE')
    \\       OR has_table_privilege(me.r, cl.oid, 'DELETE'))
    \\ORDER BY cat.tbl
;

pub const Error = error{ WriterBypassesRls, WriterRlsUnchecked };

/// Logs each problem and returns how many there are. `role`: null for the connection's own
/// role (the boot), a name to check another role from this connection (`--diagnose`).
/// `error.WriterRlsUnchecked` when the catalog cannot be read: not knowing is not a pass.
pub fn check(conn: ?*c.PGconn, role: ?[]const u8) Error!usize {
    var buf: [128]u8 = undefined;
    const role_z = std.fmt.bufPrintSentinel(&buf, "{s}", .{role orelse ""}, 0) catch return error.WriterRlsUnchecked;
    const params = [_]?[*:0]const u8{role_z.ptr};

    const rr = c.PQexecParams(conn, role_sql, 1, null, &params[0], null, null, 0);
    defer c.PQclear(rr);
    if (c.PQresultStatus(rr) != c.PGRES_TUPLES_OK or c.PQntuples(rr) != 1) {
        log.err("🔴 the writer role '{s}' could not be read from pg_roles: {s}", .{ role orelse "current_user", std.mem.span(c.PQerrorMessage(conn)) });
        return error.WriterRlsUnchecked;
    }
    const name = std.mem.span(c.PQgetvalue(rr, 0, 0));
    var problems: usize = 0;
    const rp = roleProblems(.{ .superuser = c.PQgetvalue(rr, 0, 1)[0] == 't', .bypass_rls = c.PQgetvalue(rr, 0, 2)[0] == 't' });
    inline for (.{ rp[0], rp[1] }) |p| if (p) |problem| {
        problems += 1;
        log.err("🔴 the writer role '{s}' {s}: every client's write would reach every tenant's rows. Fix: {s}", .{ name, problem.describe(), problem.remedy() });
    };

    const tr = c.PQexecParams(conn, tables_sql, 1, null, &params[0], null, null, 0);
    defer c.PQclear(tr);
    if (c.PQresultStatus(tr) != c.PGRES_TUPLES_OK) {
        log.err("🔴 the tables the writer role '{s}' may write could not be read: {s}", .{ name, std.mem.span(c.PQerrorMessage(conn)) });
        return error.WriterRlsUnchecked;
    }
    const n: usize = @intCast(c.PQntuples(tr));
    for (0..n) |i| {
        const row: c_int = @intCast(i);
        const problem = tableProblem(.{
            .rls_enabled = c.PQgetvalue(tr, row, 1)[0] == 't',
            .force_rls = c.PQgetvalue(tr, row, 2)[0] == 't',
            .inherits_owner = c.PQgetvalue(tr, row, 3)[0] == 't',
        }) orelse continue;
        problems += 1;
        log.err("🔴 the writer role '{s}' {s} ('{s}'): a client's write could land in another tenant's rows. Fix: {s}", .{ name, problem.describe(), std.mem.span(c.PQgetvalue(tr, row, 0)), problem.remedy() });
    }
    if (problems == 0) log.info("✅ the writer role '{s}' is bound by row-level security on its {d} writable tenant-scoped table(s)", .{ name, n });
    return problems;
}

/// At boot, on the writer's own connection: refuse to start on any problem.
pub fn bootCheck(conn: ?*c.PGconn) Error!void {
    const problems = try check(conn, null);
    if (problems > 0) {
        log.err("🔴 FATAL: refusing to start: {d} way(s) for the writer role to escape row-level security (above)", .{problems});
        return error.WriterBypassesRls;
    }
}

test "roleProblems: each attribute is its own problem" {
    const none = roleProblems(.{ .superuser = false, .bypass_rls = false });
    try std.testing.expect(none[0] == null and none[1] == null);
    const both = roleProblems(.{ .superuser = true, .bypass_rls = true });
    try std.testing.expectEqual(Problem.superuser, both[0].?);
    try std.testing.expectEqual(Problem.bypass_rls, both[1].?);
    try std.testing.expectEqual(Problem.bypass_rls, roleProblems(.{ .superuser = false, .bypass_rls = true })[1].?);
}

test "tableProblem: an owner is fine only under FORCE; disabled RLS is always a problem" {
    try std.testing.expect(tableProblem(.{ .rls_enabled = true, .force_rls = false, .inherits_owner = false }) == null);
    try std.testing.expectEqual(Problem.owner_not_forced, tableProblem(.{ .rls_enabled = true, .force_rls = false, .inherits_owner = true }).?);
    try std.testing.expect(tableProblem(.{ .rls_enabled = true, .force_rls = true, .inherits_owner = true }) == null);
    try std.testing.expectEqual(Problem.rls_disabled, tableProblem(.{ .rls_enabled = false, .force_rls = true, .inherits_owner = false }).?);
    try std.testing.expectEqual(Problem.rls_disabled, tableProblem(.{ .rls_enabled = false, .force_rls = false, .inherits_owner = true }).?);
}
