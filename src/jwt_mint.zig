//! Mint NATS user JWTs — the bridge as online signer (NOTES: the JWT mint flow).
//!
//! A user JWT under a SCOPED signing key carries NO permissions: just the name,
//! the user's public key, the tenant tag and an expiry — `pub:{} sub:{}` are
//! REQUIRED-EMPTY (the server refuses anything else from a scoped issuer). The
//! grants live in the account JWT's role template, preloaded in the server conf;
//! the signature by THIS key is what selects them. So compromise of this seed can
//! only ever mint more clients — never widen a permission.
//!
//! Wire shape: `base64url(header).base64url(claims)` signed ed25519, signature
//! base64url-appended. `jti` is the base32(sha256) of the claims serialized with
//! an empty jti — the same convention the Go jwt library uses; the server treats
//! it as an opaque ID, so self-consistency is what matters.

const std = @import("std");
const nats = @import("nats");

const b64 = std.base64.url_safe_no_pad.Encoder;

/// RFC 4648 base32, upper-case, no padding — what nkeys/jti use. std has none.
fn base32Encode(out: []u8, input: []const u8) []const u8 {
    const alphabet = "ABCDEFGHIJKLMNOPQRSTUVWXYZ234567";
    var acc: u16 = 0;
    var bits: u4 = 0;
    var n: usize = 0;
    for (input) |byte| {
        acc = (acc << 8) | byte;
        bits += 8;
        while (bits >= 5) {
            bits -= 5;
            out[n] = alphabet[@as(usize, (acc >> bits) & 0x1f)];
            n += 1;
        }
    }
    if (bits > 0) {
        out[n] = alphabet[@as(usize, (acc << (5 - bits)) & 0x1f)];
        n += 1;
    }
    return out[0..n];
}

pub const MintError = error{ BadSeed, OutOfMemory };

/// A user public key that decodes: base32, the CRC, the 'U' prefix and a valid Ed25519 point.
/// The length and first letter are not enough: `user_pub` becomes the JWT's `sub`, and an invite
/// is spent on it. nkeys has no public decoder, but `verify` decodes the key before it looks at
/// the signature: an error is a bad key, `false` (an all-zero signature never verifies) a good one.
pub fn isUserKey(text: []const u8) bool {
    _ = nats.nkeys.verify(.user, text, "", @splat(0)) catch return false;
    return true;
}

/// `s` as the inside of a JSON string. A tenant may hold `"` or `\` (the database's tenant guard
/// refuses only what cannot be a subject token), and unescaped it would close its tag and open
/// another: `acme","tenant:globex` was two tags, and the role template's `{{tag(tenant)}}` expands
/// each, so the JWT would carry globex's grants too.
fn appendJsonEscaped(a: std.mem.Allocator, out: *std.ArrayList(u8), s: []const u8) !void {
    for (s) |ch| switch (ch) {
        '"' => try out.appendSlice(a, "\\\""),
        '\\' => try out.appendSlice(a, "\\\\"),
        0...0x1f, 0x7f => try out.print(a, "\\u{x:0>4}", .{ch}),
        else => try out.append(a, ch),
    };
}

fn jsonEscaped(a: std.mem.Allocator, s: []const u8) ![]u8 {
    var out: std.ArrayList(u8) = .empty;
    errdefer out.deinit(a);
    try appendJsonEscaped(a, &out, s);
    return out.toOwnedSlice(a);
}

/// Returns the signed JWT (caller frees). `signing_seed_text` is the scoped
/// signing key's seed ("SA..."), `account_pub` the account's public key ("A..."),
/// `user_pub` the client-generated user public key ("U...") — the seed side of
/// that pair never reaches this process.
/// Sign an arbitrary claims document (operator and account JWTs for `--init-nats`;
/// `mint` above stays the user-JWT path). `claims_pre` must contain `jti_token`
/// exactly once: the jti is the base32(sha256) of the document with the token
/// replaced by the empty string — the Go jwt library's convention, and the server
/// treats it as opaque, so self-consistency is all that matters.
pub fn signClaims(
    allocator: std.mem.Allocator,
    kp: *nats.nkeys.SeedKeyPair,
    claims_pre: []const u8,
    jti_token: []const u8,
) ![]u8 {
    const hashed = try std.mem.replaceOwned(u8, allocator, claims_pre, jti_token, "");
    defer allocator.free(hashed);
    var digest: [32]u8 = undefined;
    std.crypto.hash.sha2.Sha256.hash(hashed, &digest, .{});
    var jti_buf: [56]u8 = undefined;
    const jti = base32Encode(&jti_buf, &digest);
    const claims = try std.mem.replaceOwned(u8, allocator, claims_pre, jti_token, jti);
    defer allocator.free(claims);

    const header = "{\"typ\":\"JWT\",\"alg\":\"ed25519-nkey\"}";
    var out: std.ArrayList(u8) = .empty;
    errdefer out.deinit(allocator);
    const h64_len = b64.calcSize(header.len);
    const c64_len = b64.calcSize(claims.len);
    try out.ensureTotalCapacity(allocator, h64_len + 1 + c64_len + 1 + b64.calcSize(64));
    out.items.len = h64_len;
    _ = b64.encode(out.items[0..h64_len], header);
    try out.append(allocator, '.');
    const c_start = out.items.len;
    out.items.len += c64_len;
    _ = b64.encode(out.items[c_start..], claims);
    const sig = try kp.sign(out.items);
    try out.append(allocator, '.');
    const s_start = out.items.len;
    out.items.len += b64.calcSize(64);
    _ = b64.encode(out.items[s_start..], &sig);
    return out.toOwnedSlice(allocator);
}

pub fn mint(
    allocator: std.mem.Allocator,
    signing_seed_text: []const u8,
    account_pub: []const u8,
    principal: []const u8,
    /// §10fn: every tenant the principal belongs to — one `tenant:<t>` tag each. The
    /// server expands `{{tag(tenant)}}` once per value (a Cartesian product over the
    /// template), so a principal in two tenants reads both streams from ONE template.
    tenants: []const []const u8,
    user_pub: []const u8,
    ttl_seconds: i64,
    now_unix: i64,
) MintError![]u8 {
    var kp = nats.nkeys.SeedKeyPair.fromSeed(signing_seed_text) catch return error.BadSeed;
    defer kp.wipe();
    var iss_buf: [nats.nkeys.public_key_text_len]u8 = undefined;
    const iss = kp.publicKeyText(&iss_buf);

    const iat = now_unix;
    const exp = now_unix + ttl_seconds;

    // Claims twice: once with jti empty (hashed), once with the real jti. Field
    // order only matters for self-consistency — the server never recomputes it.
    const claims_fmt =
        "{{\"jti\":\"{s}\",\"iat\":{d},\"exp\":{d},\"iss\":\"{s}\",\"name\":\"{s}\",\"sub\":\"{s}\"," ++
        "\"nats\":{{\"pub\":{{}},\"sub\":{{}}," ++
        "\"issuer_account\":\"{s}\",\"tags\":[{s}],\"type\":\"user\",\"version\":2}}}}";

    // Every string from outside this function is escaped: the principal and tenants come from the
    // database, user_pub from the request.
    var tags: std.ArrayList(u8) = .empty;
    defer tags.deinit(allocator);
    for (tenants, 0..) |t, i| {
        if (i > 0) try tags.append(allocator, ',');
        try tags.appendSlice(allocator, "\"tenant:");
        try appendJsonEscaped(allocator, &tags, t);
        try tags.append(allocator, '"');
    }
    const name = try jsonEscaped(allocator, principal);
    defer allocator.free(name);
    const sub = try jsonEscaped(allocator, user_pub);
    defer allocator.free(sub);
    const acct = try jsonEscaped(allocator, account_pub);
    defer allocator.free(acct);
    const hashed = try std.fmt.allocPrint(allocator, claims_fmt, .{ "", iat, exp, iss, name, sub, acct, tags.items });
    defer allocator.free(hashed);
    var digest: [32]u8 = undefined;
    std.crypto.hash.sha2.Sha256.hash(hashed, &digest, .{});
    var jti_buf: [56]u8 = undefined;
    const jti = base32Encode(&jti_buf, &digest);

    const claims = try std.fmt.allocPrint(allocator, claims_fmt, .{ jti, iat, exp, iss, name, sub, acct, tags.items });
    defer allocator.free(claims);

    const header = "{\"typ\":\"JWT\",\"alg\":\"ed25519-nkey\"}";

    var out: std.ArrayList(u8) = .empty;
    errdefer out.deinit(allocator);
    const h64_len = b64.calcSize(header.len);
    const c64_len = b64.calcSize(claims.len);
    try out.ensureTotalCapacity(allocator, h64_len + 1 + c64_len + 1 + b64.calcSize(64));
    out.items.len = h64_len;
    _ = b64.encode(out.items[0..h64_len], header);
    try out.append(allocator, '.');
    const c_start = out.items.len;
    out.items.len += c64_len;
    _ = b64.encode(out.items[c_start..], claims);

    // The signature covers exactly the "header.claims" ASCII.
    const sig = kp.sign(out.items) catch return error.BadSeed;
    try out.append(allocator, '.');
    const s_start = out.items.len;
    out.items.len += b64.calcSize(64);
    _ = b64.encode(out.items[s_start..], &sig);

    return out.toOwnedSlice(allocator);
}

fn testKey(t: nats.nkeys.KeyType, fill: u8, seed_buf: *[nats.nkeys.seed_text_len]u8) []const u8 {
    const raw: [32]u8 = @splat(fill);
    return nats.nkeys.encodeSeed(t, &raw, seed_buf);
}

test "mint: a tenant or a name holding quotes stays one string, never a second tag" {
    const a = std.testing.allocator;
    var sk_buf: [nats.nkeys.seed_text_len]u8 = undefined;
    var acct_buf: [nats.nkeys.seed_text_len]u8 = undefined;
    var user_buf: [nats.nkeys.seed_text_len]u8 = undefined;
    var acct_kp = try nats.nkeys.SeedKeyPair.fromSeed(testKey(.account, 2, &acct_buf));
    var user_kp = try nats.nkeys.SeedKeyPair.fromSeed(testKey(.user, 3, &user_buf));
    var acct_pub: [nats.nkeys.public_key_text_len]u8 = undefined;
    var user_pub: [nats.nkeys.public_key_text_len]u8 = undefined;

    const evil_tenant = "acme\",\"tenant:globex";
    const evil_name = "eve\\\",\"x\":\"y";
    const jwt = try mint(a, testKey(.account, 1, &sk_buf), acct_kp.publicKeyText(&acct_pub), evil_name, &.{evil_tenant}, user_kp.publicKeyText(&user_pub), 60, 1_700_000_000);
    defer a.free(jwt);

    var parts = std.mem.splitScalar(u8, jwt, '.');
    _ = parts.next();
    const c64 = parts.next().?;
    const dec = std.base64.url_safe_no_pad.Decoder;
    const claims = try a.alloc(u8, try dec.calcSizeForSlice(c64));
    defer a.free(claims);
    try dec.decode(claims, c64);

    const parsed = try std.json.parseFromSlice(std.json.Value, a, claims, .{});
    defer parsed.deinit();
    const root = parsed.value.object;
    try std.testing.expectEqualStrings(evil_name, root.get("name").?.string);
    try std.testing.expect(root.get("x") == null);
    const tags = root.get("nats").?.object.get("tags").?.array.items;
    try std.testing.expectEqual(@as(usize, 1), tags.len);
    try std.testing.expectEqualStrings("tenant:" ++ evil_tenant, tags[0].string);
}

test "isUserKey: only a key that decodes, with its checksum and the user prefix" {
    var buf: [nats.nkeys.seed_text_len]u8 = undefined;
    var kp = try nats.nkeys.SeedKeyPair.fromSeed(testKey(.user, 7, &buf));
    var pub_buf: [nats.nkeys.public_key_text_len]u8 = undefined;
    const good = kp.publicKeyText(&pub_buf);
    try std.testing.expect(isUserKey(good));

    var bad = pub_buf;
    bad[20] = if (bad[20] == 'A') 'B' else 'A'; // one letter off: the CRC no longer matches
    try std.testing.expect(!isUserKey(&bad));
    try std.testing.expect(!isUserKey("UAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA")); // the old check's shape: length and prefix only
    try std.testing.expect(!isUserKey("U\",\"nats\":{\"pub\":{\"allow\":[\">\"]}},\"x\":\"AAAAAAAAAAAAAAAA"));

    var acct_buf: [nats.nkeys.seed_text_len]u8 = undefined;
    var acct = try nats.nkeys.SeedKeyPair.fromSeed(testKey(.account, 7, &acct_buf));
    var acct_pub: [nats.nkeys.public_key_text_len]u8 = undefined;
    try std.testing.expect(!isUserKey(acct.publicKeyText(&acct_pub))); // an account key, not a user's
}
