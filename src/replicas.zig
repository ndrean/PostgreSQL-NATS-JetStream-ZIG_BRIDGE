//! How many copies JetStream keeps of every stream, KV bucket and object store this hub
//! creates (`NATS_REPLICAS`): 1 on a single nats-server, 3 in a three-member cluster, so
//! that losing one member loses nothing. Set once at startup by each process that creates
//! them (the bridge, admission), before any thread starts; the bridge also brings the
//! streams that already exist to this count at boot (`bridge.reconcileReplicas`).
const std = @import("std");

pub const max = 5; // JetStream's own ceiling

pub var count: u8 = 1;

/// Reads `NATS_REPLICAS` into `count`. An unparsable value or one outside 1..5 is refused:
/// a typo must not leave a cluster's streams with one copy.
pub fn load(init: *const std.process.Init) !void {
    count = try parse(init.minimal.environ.getPosix("NATS_REPLICAS"));
}

pub fn parse(raw: ?[]const u8) !u8 {
    const text = raw orelse return 1;
    const n = std.fmt.parseInt(u8, std.mem.trim(u8, text, " \t"), 10) catch return error.InvalidReplicas;
    if (n < 1 or n > max) return error.InvalidReplicas;
    return n;
}

test "NATS_REPLICAS: unset is one copy, 1..5 accepted, anything else refused" {
    try std.testing.expectEqual(@as(u8, 1), try parse(null));
    try std.testing.expectEqual(@as(u8, 3), try parse("3"));
    try std.testing.expectEqual(@as(u8, 5), try parse(" 5 "));
    try std.testing.expectError(error.InvalidReplicas, parse("0"));
    try std.testing.expectError(error.InvalidReplicas, parse("6"));
    try std.testing.expectError(error.InvalidReplicas, parse("three"));
    try std.testing.expectError(error.InvalidReplicas, parse(""));
}
