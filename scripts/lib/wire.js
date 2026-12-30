'use strict';

/**
 * The Malachi binary wire protocol, in Node.js: a faithful port of lib/malachi/wire.ex.
 *
 * Every message is a length-prefixed frame:
 *
 *   Frame:     <len:u32> <body>
 *   Request:   <api_key:u16> <correlation_id:u32> <payload>
 *   Response:  <correlation_id:u32> <error_code:u16> <payload>   // 0 = ok, 1 = error (reason string)
 *
 * A string is length-prefixed with a presence flag (0 => null, 1 => <len:u32><bytes>). Records travel in
 * batches (`encodeBatch`), on producer and consume streams and in `fetch_range` pages, where a record read
 * carries its raw position in its range.
 *
 * A position travels in two forms (see lib/malachi/wire.ex). Raw, [sourceIndex, offset]: what a
 * consume_ack carries and what a consume batch puts beside each record, transport a reader keeps to itself.
 * As a token, opaque: what an application holds, resumes from and commits, never computes. Here a token is
 * the lowercase hex of its bytes (at most 64 bytes), handed back to the server as it came; the server mints
 * every token, this module never builds one.
 */

const API = {
  auth: 0,
  createTopic: 1,
  leaveGroup: 7,
  // admin user management (require the admin permission)
  createUser: 8,
  deleteUser: 9,
  changePassword: 10,
  listUsers: 11,
  // the client certificate presented at the TLS handshake authenticates the connection (Malachi.Wire mtls_auth)
  mtlsAuth: 12,
  // admin per-topic ACL management (require the admin permission)
  grantAcl: 14,
  revokeAcl: 15,
  listAcls: 16,
  // admin storage policies (require the admin permission, #194)
  definePolicy: 17,
  deletePolicy: 18,
  listPolicies: 19,
  bindTopicPolicy: 20,
  getTopicPolicy: 21,
  // admin console roles (require the admin permission, #228)
  setRole: 22,
  listUsersWithRoles: 23,
  // streams, routing and groups (#275, see "Streams, routing and groups" in lib/malachi/wire.ex)
  clusterState: 24,
  topicRoutes: 25,
  openStream: 26,
  append: 27,
  closeStream: 28,
  consumeAck: 30,
  joinGroup: 32,
  groupHeartbeat: 33,
  commitOffsets: 34,
  // 29 and 31 were these two before a page carried batches as they are stored
  openConsume: 39,
  fetchRange: 40,
};

const OK = 0;
const ERROR = 1;

// ---- primitives ----

function u16(n) {
  const b = Buffer.allocUnsafe(2);
  b.writeUInt16BE(n, 0);
  return b;
}

function u32(n) {
  const b = Buffer.allocUnsafe(4);
  b.writeUInt32BE(n, 0);
  return b;
}

function u64(n) {
  const b = Buffer.allocUnsafe(8);
  b.writeBigUInt64BE(BigInt(n), 0);
  return b;
}

// length-prefixed string with a presence flag; `null`/`undefined` encode as absent (flag 0).
function putStr(s) {
  if (s === null || s === undefined) return Buffer.from([0]);
  const bytes = Buffer.isBuffer(s) ? s : Buffer.from(s, 'utf8');
  return Buffer.concat([Buffer.from([1]), u32(bytes.length), bytes]);
}

// A cursor over a Buffer, reading the same shapes the Elixir codec writes.
class Reader {
  constructor(buffer) {
    this.buf = buffer;
    this.pos = 0;
  }
  u16() {
    const v = this.buf.readUInt16BE(this.pos);
    this.pos += 2;
    return v;
  }
  u32() {
    const v = this.buf.readUInt32BE(this.pos);
    this.pos += 4;
    return v;
  }
  u64() {
    const v = this.buf.readBigUInt64BE(this.pos);
    this.pos += 8;
    return v;
  }
  u8() {
    const v = this.buf.readUInt8(this.pos);
    this.pos += 1;
    return v;
  }
  // a u64 as a Number when it is exact as one, a BigInt past 2^53
  num64() {
    const v = this.u64();
    return v <= BigInt(Number.MAX_SAFE_INTEGER) ? Number(v) : v;
  }
  // a counted list: <count:u16> item*
  list(take) {
    const count = this.u16();
    const items = [];
    for (let i = 0; i < count; i++) items.push(take(this));
    return items;
  }
  bytes(len) {
    const v = this.buf.subarray(this.pos, this.pos + len);
    this.pos += len;
    return v;
  }
  // presence-flagged string: returns null or a utf8 string
  str() {
    const flag = this.buf.readUInt8(this.pos);
    this.pos += 1;
    if (flag === 0) return null;
    const len = this.u32();
    return this.bytes(len).toString('utf8');
  }
}

// ---- framing / envelope ----

function encodeFrame(body) {
  return Buffer.concat([u32(body.length), body]);
}

// The largest frame this client will accept from the server: the server's own max_frame_size
// (config/config.exs), which is also the most an appended batch may inflate to, and room for what the server
// adds to the one record such a batch can be (the expiry it stamps, its position, the page around it).
// Without a cap, a hostile or MITM server can declare a 4 GiB length and dribble bytes, and the client's
// buffer grows toward it until the process runs out of memory. The server bounds the client's input the same
// way (frame_too_large in lib/malachi/wire.ex); this bounds the server's.
const MAX_FRAME_BYTES = 16 * 1024 * 1024 + 1024;

// Peels one frame off a buffer: { body, rest }, null if the whole frame is not present yet, or throws on a
// declared length past the cap (which no honest server would send).
function decodeFrame(buffer) {
  if (buffer.length < 4) return null;
  const len = buffer.readUInt32BE(0);
  if (len > MAX_FRAME_BYTES) throw new Error(`frame_too_large: ${len} > ${MAX_FRAME_BYTES}`);
  if (buffer.length < 4 + len) return null;
  return { body: buffer.subarray(4, 4 + len), rest: buffer.subarray(4 + len) };
}

// One buffer for the whole frame, so the payload is copied once: an append's payload is its batch.
function encodeRequest(apiKey, correlationId, payload) {
  const buf = Buffer.allocUnsafe(10 + payload.length);
  buf.writeUInt32BE(6 + payload.length, 0);
  buf.writeUInt16BE(apiKey, 4);
  buf.writeUInt32BE(correlationId, 6);
  payload.copy(buf, 10);
  return buf;
}

function decodeResponse(body) {
  const r = new Reader(body);
  const correlationId = r.u32();
  const errorCode = r.u16();
  return { correlationId, errorCode, payload: body.subarray(r.pos) };
}

// ---- operation payloads ----

function encodeAuthReq(username, password) {
  return Buffer.concat([putStr(username), putStr(password)]);
}

// auth response / an error response both carry a single string (token, or the error reason).
function decodeString(payload) {
  return new Reader(payload).str();
}

function encodeCreateTopicReq(topic, keyspaceBits) {
  return Buffer.concat([putStr(topic), Buffer.from([keyspaceBits])]);
}

// records: [{ key?, value, headers?: {k:v}, timestamp? }]
function encodeRecord(record) {
  const part = recordPart(record);
  const buf = Buffer.allocUnsafe(part.size);
  writeRecordPart(buf, 0, part);
  return buf;
}

// A record's fields as encodeRecord lays them out, with the bytes it takes: what a batch writes, record by
// record, into one buffer rather than into a buffer per field and per record.
function recordPart(record) {
  const key = record.key ?? null;
  const keyBytes = key === null ? null : Buffer.isBuffer(key) ? key : Buffer.from(key, 'utf8');
  const value = Buffer.isBuffer(record.value) ? record.value : Buffer.from(String(record.value), 'utf8');
  const headers = Object.entries(record.headers || {});
  const headerBody = Buffer.concat(headers.map(([k, v]) => Buffer.concat([putStr(k), putStr(String(v))])));
  const timestamp = record.timestamp !== undefined ? record.timestamp : Date.now();
  const size = (keyBytes === null ? 1 : 5 + keyBytes.length) + 4 + value.length + 8 + 4 + headerBody.length;
  return { keyBytes, value, timestamp, headerCount: headers.length, headerBody, size };
}

// Writes `part` (recordPart/1) into `buf` at `off`; returns the offset past it.
function writeRecordPart(buf, off, { keyBytes, value, timestamp, headerCount, headerBody }) {
  if (keyBytes === null) {
    buf[off] = 0;
    off += 1;
  } else {
    buf[off] = 1;
    buf.writeUInt32BE(keyBytes.length, off + 1);
    off += 5 + keyBytes.copy(buf, off + 5);
  }
  buf.writeUInt32BE(value.length, off);
  off += 4 + value.copy(buf, off + 4);
  // a millisecond count is a safe integer, written as two halves rather than through a BigInt per record
  if (Number.isSafeInteger(timestamp) && timestamp >= 0) {
    buf.writeUInt32BE(Math.floor(timestamp / 0x100000000), off);
    buf.writeUInt32BE(timestamp % 0x100000000, off + 4);
  } else {
    buf.writeBigUInt64BE(BigInt(timestamp), off);
  }
  buf.writeUInt32BE(headerCount, off + 8);
  return off + 12 + headerBody.copy(buf, off + 12);
}

function decodeRecord(r) {
  const key = r.str();
  const valueLen = r.u32();
  const value = r.bytes(valueLen);
  const timestamp = r.u64();
  const headerCount = r.u32();
  const headers = {};
  for (let i = 0; i < headerCount; i++) {
    const k = r.str();
    headers[k] = r.str();
  }
  return { key, value, timestamp, headers };
}

function encodeLeaveGroupReq(topic, group, member) {
  return Buffer.concat([putStr(topic), putStr(group), putStr(member)]);
}

// ---- admin user management (permissions are byte strings: "admin"/"produce"/"consume") ----

// permission list: <count::u32, putStr(perm)*>. `perms` is an array of strings.
function putPerms(perms) {
  const body = Buffer.concat(perms.map((p) => putStr(String(p))));
  return Buffer.concat([u32(perms.length), body]);
}

function encodeCreateUserReq(username, password, permissions) {
  return Buffer.concat([putStr(username), putStr(password), putPerms(permissions)]);
}

function encodeDeleteUserReq(username) {
  return putStr(username);
}

function encodeChangePasswordReq(username, newPassword) {
  return Buffer.concat([putStr(username), putStr(newPassword)]);
}

// list_users response: <count::u32, (putStr(username), <count::u32, putStr(perm)*>)*>, no hashes.
function decodeListUsersResp(payload) {
  const r = new Reader(payload);
  const count = r.u32();
  const users = [];
  for (let i = 0; i < count; i++) {
    const username = r.str();
    const permCount = r.u32();
    const permissions = [];
    for (let j = 0; j < permCount; j++) permissions.push(r.str());
    users.push({ username, permissions });
  }
  return users;
}

// ---- admin console roles (#228). A role is "viewer"/"editor"/"admin", or null for no role. ----

function encodeSetRoleReq(username, role) {
  return Buffer.concat([putStr(username), putStr(role ?? null)]);
}

// list_users_with_roles response: <count::u32, (putStr(username), <count::u32, putStr(perm)*>, putStr(role))*>.
function decodeListUsersWithRolesResp(payload) {
  const r = new Reader(payload);
  const count = r.u32();
  const users = [];
  for (let i = 0; i < count; i++) {
    const username = r.str();
    const permCount = r.u32();
    const permissions = [];
    for (let j = 0; j < permCount; j++) permissions.push(r.str());
    users.push({ username, permissions, role: r.str() });
  }
  expectEnd(r);
  return users;
}

// admin per-topic ACL management. operation is "produce"/"consume"; pattern is a topic or a *-suffixed prefix.
// grant and revoke share the request shape.
function encodeAclReq(username, operation, pattern) {
  return Buffer.concat([putStr(username), putStr(operation), putStr(pattern)]);
}

function encodeListAclsReq(username) {
  return putStr(username);
}

// list_acls response: <count::u32, (putStr(operation), putStr(resource))*>.
function decodeListAclsResp(payload) {
  const r = new Reader(payload);
  const count = r.u32();
  const acls = [];
  for (let i = 0; i < count; i++) {
    const operation = r.str();
    const resource = r.str();
    acls.push({ operation, resource });
  }
  return acls;
}

// ---- admin storage policies ----
//
// A policy travels as a counted list of self-describing fields: <count:u16> then, per field,
// putStr(name) and a value tagged with its own type:
//
//   <0:u8>                    null (the rule is off)
//   <1:u8><integer:u64>       a non-negative integer bound
//   <2:u8><len:u32><bytes>    a string
//   <3:u8><count:u16>(putStr)*  a list of strings
//
// A field left out inherits the cluster's global value, so "inherit", "off" (null) and 0 stay distinct.
// Fields are [name, value] pairs, in the order given. The server refuses an unknown field by name.

// The settable fields and how the CLI parses each one: a mirror of Malachi.Cluster.Policy.fields/0, kept
// in step by test/scripts/policy_js_test.exs. A field this table lacks is still sent (as an integer when it
// is all digits, else as a string) and the server answers it by name.
const POLICY_FIELDS = {
  'retention.max_age_ms': 'bound',
  'retention.max_bytes': 'bound',
  'retention.segment_max_age_ms': 'bound',
  'retention.max_records': 'bound',
  consumer_groups: 'names',
  'retention.max_pin_age_ms': 'bound',
  'retention.max_pin_bytes': 'bound',
  backlog_max_bytes: 'bound',
  default_ttl_ms: 'bound',
  spread_by: 'attribute',
};

const U64_MAX = 2n ** 64n - 1n;
const RESOLUTIONS = ['none', 'resolved', 'unresolved'];
const ORIGINS = ['global', 'policy', 'unresolved_backstop'];

function putValue(value) {
  if (value === null || value === undefined) return Buffer.from([0]);
  if (typeof value === 'string') {
    const bytes = Buffer.from(value, 'utf8');
    return Buffer.concat([Buffer.from([2]), u32(bytes.length), bytes]);
  }
  if (Array.isArray(value) && value.every((item) => typeof item === 'string')) {
    return Buffer.concat([Buffer.from([3]), u16(value.length), ...value.map(putStr)]);
  }
  // A number is taken only while it is exact: past 2^53 it has already been rounded, and sending it
  // would set a different bound than the caller wrote. Larger bounds travel as a BigInt, up to the
  // 2^64 - 1 the wire carries.
  if (
    (typeof value === 'number' && Number.isSafeInteger(value) && value >= 0) ||
    (typeof value === 'bigint' && value >= 0n && value <= U64_MAX)
  ) {
    return Buffer.concat([Buffer.from([1]), u64(value)]);
  }
  throw new Error(`a policy value is null, a non-negative integer, a string or a list of strings, got: ${value}`);
}

function putFields(fields) {
  return Buffer.concat([u16(fields.length), ...fields.map(([name, value]) => Buffer.concat([putStr(name), putValue(value)]))]);
}

// Integers past 2^53 come back as BigInt, so a large byte budget is never rounded.
function readValue(r) {
  const tag = r.bytes(1).readUInt8(0);
  if (tag === 0) return null;
  if (tag === 1) {
    const v = r.u64();
    return v <= BigInt(Number.MAX_SAFE_INTEGER) ? Number(v) : v;
  }
  if (tag === 2) return r.bytes(r.u32()).toString('utf8');
  if (tag === 3) {
    const count = r.u16();
    const items = [];
    for (let i = 0; i < count; i++) items.push(r.str());
    return items;
  }
  throw new Error(`unknown policy value tag ${tag}`);
}

function readFields(r) {
  const count = r.u16();
  const fields = [];
  for (let i = 0; i < count; i++) fields.push([r.str(), readValue(r)]);
  return fields;
}

function expectEnd(r) {
  if (r.pos !== r.buf.length) throw new Error(`${r.buf.length - r.pos} trailing bytes`);
}

function codeOf(table, code) {
  if (code >= table.length) throw new Error(`unknown code ${code}`);
  return table[code];
}

function encodeDefinePolicyReq(name, fields) {
  return Buffer.concat([putStr(name), putFields(fields)]);
}

function encodeDeletePolicyReq(name, force) {
  return Buffer.concat([putStr(name), Buffer.from([force ? 1 : 0])]);
}

function encodeListPoliciesReq() {
  return Buffer.alloc(0);
}

// list_policies response: <count:u32> then (putStr(name), fields)*. Returns [[name, fields], ...].
function decodeListPoliciesResp(payload) {
  const r = new Reader(payload);
  const count = r.u32();
  const policies = [];
  for (let i = 0; i < count; i++) policies.push([r.str(), readFields(r)]);
  expectEnd(r);
  return policies;
}

// A null name detaches the topic from its policy.
function encodeBindTopicPolicyReq(topic, name) {
  return Buffer.concat([putStr(topic), putStr(name)]);
}

function encodeGetTopicPolicyReq(topic) {
  return putStr(topic);
}

// get_topic_policy response: putStr(topic), putStr(policy), resolution:u8, has_definition:u8, [fields],
// <count:u16> then (putStr(name), value, origin:u8)*.
function decodeTopicPolicyResp(payload) {
  const r = new Reader(payload);
  const topic = r.str();
  const policy = r.str();
  const resolution = codeOf(RESOLUTIONS, r.bytes(1).readUInt8(0));
  const hasDefinition = r.bytes(1).readUInt8(0);
  if (hasDefinition > 1) throw new Error(`bad definition flag ${hasDefinition}`);
  const definition = hasDefinition === 1 ? readFields(r) : null;
  const count = r.u16();
  const effective = [];
  for (let i = 0; i < count; i++) {
    const name = r.str();
    const value = readValue(r);
    effective.push([name, value, codeOf(ORIGINS, r.bytes(1).readUInt8(0))]);
  }
  expectEnd(r);
  return { topic, policy, resolution, definition, effective };
}

// ---- streams, routing and groups (keys 24 to 34, 39 and 40, see lib/malachi/wire.ex) ----

const zlib = require('zlib');

const BROKER_STATUSES = ['alive', 'suspect', 'dead'];
const RANGE_STATES = ['active', 'sealed'];
const CODECS = ['none', 'zstd'];
// how the batches of a consume page are framed, by code
const PAGE_LAYOUTS = ['stored', 'positioned'];
const PUSH_KINDS = ['append_ack', 'moved', 'records'];

function u8(n) {
  return Buffer.from([n]);
}

function codeIn(table, name) {
  const code = table.indexOf(name);
  if (code < 0) throw new Error(`unknown name ${name}`);
  return code;
}

// A counted list: <count:u16> item*
function putList(items, put) {
  return Buffer.concat([u16(items.length), ...items.map(put)]);
}

// A raw position is [sourceIndex, offset]: the source in a range's history (an ancestor, or the range
// itself) and an offset in it.
function putPosition([source, offset]) {
  return Buffer.concat([u16(source), u64(offset)]);
}

function readPosition(r) {
  return [r.u16(), r.num64()];
}

// The longest token a frame carries, in bytes.
const MAX_TOKEN_BYTES = 64;

// A position token: <len:u8> <token>, the token given as the lowercase hex of its bytes.
function putToken(token) {
  if (typeof token !== 'string' || !/^([0-9a-f]{2})*$/.test(token) || token.length > 2 * MAX_TOKEN_BYTES) {
    throw new Error(`a position token is the hex of at most ${MAX_TOKEN_BYTES} bytes, not ${JSON.stringify(token)}`);
  }
  const bytes = Buffer.from(token, 'hex');
  return Buffer.concat([u8(bytes.length), bytes]);
}

function readToken(r) {
  const len = r.u8();
  if (len > MAX_TOKEN_BYTES) throw new Error(`a position token of ${len} bytes, past ${MAX_TOKEN_BYTES}`);
  if (r.pos + len > r.buf.length) throw new Error('a position token cut short');
  return r.bytes(len).toString('hex');
}

// The order of two position tokens: 'lt', 'eq' or 'gt' when both are version 1 tokens (19 bytes, the first
// 1) of one topic and one issuer, the first 9 bytes, else 'incomparable', as Malachi.Position.compare/2
// answers. Then the order of the rest is the order of their positions. Two tokens are compared as they
// are, never taken apart: the end of one source and the start of the next name the same next record and
// still compare 'lt'.
function comparePositions(a, b) {
  const v1 = (t) => typeof t === 'string' && /^01[0-9a-f]{36}$/.test(t);
  if (!v1(a) || !v1(b) || a.slice(0, 18) !== b.slice(0, 18)) return 'incomparable';
  if (a === b) return 'eq';
  return a < b ? 'lt' : 'gt';
}

// Where a consume starts: 'earliest', 'latest', { position: token } or { committed: group }.
function putStart(start) {
  if (start === 'earliest') return u8(0);
  if (start === 'latest') return u8(1);
  if (start && typeof start === 'object' && 'position' in start) return Buffer.concat([u8(2), putToken(start.position)]);
  if (start && typeof start === 'object' && 'committed' in start) return Buffer.concat([u8(3), putStr(start.committed)]);
  throw new Error(`unknown start ${JSON.stringify(start)}`);
}

// The codecs a reader accepts, as a bitmask (bit n for codec code n).
function putAccept(codecs) {
  return u8(codecs.reduce((mask, codec) => mask | (1 << codeIn(CODECS, codec)), 0));
}

function readRouteSegment(r) {
  if (r.u8() === 0) return null;
  return { segment: r.u32(), primary: r.str() };
}

function encodeClusterStateReq() {
  return Buffer.alloc(0);
}

function decodeClusterStateResp(payload) {
  const r = new Reader(payload);
  const version = r.num64();
  const streamsEnabled = r.u8() === 1;
  const brokers = r.list((x) => ({ id: x.str(), host: x.str(), port: x.u16(), status: codeOf(BROKER_STATUSES, x.u8()) }));
  const vnodes = r.list((x) => x.u32());
  expectEnd(r);
  return { version, streams_enabled: streamsEnabled, brokers, vnodes };
}

function encodeTopicRoutesReq(topic) {
  return putStr(topic);
}

function decodeTopicRoutesResp(payload) {
  const r = new Reader(payload);
  const topic = r.str();
  const version = r.num64();
  const keyspaceBits = r.u8();
  const ranges = r.list((x) => ({
    range: x.u32(),
    key_start: x.num64(),
    key_end: x.num64(),
    state: codeOf(RANGE_STATES, x.u8()),
    segment: readRouteSegment(x),
  }));
  expectEnd(r);
  return { topic, version, keyspace_bits: keyspaceBits, ranges };
}

// The window a stream opens with: an integer from 1 to 2^32 - 1 in each count, as Malachi.Wire requires.
// Checked before encoding, because writeUInt32BE turns its argument into a number without a word: undefined,
// NaN, null or a non-numeric string as 0, a numeric string as its value, a fraction truncated. It throws
// only outside 0 to 2^32 - 1.
function openWindow(counts) {
  if (!counts.every((count) => Number.isInteger(count) && count >= 1 && count <= 0xffffffff)) {
    throw new Error(`a stream opens with a window from 1 to 4294967295, not ${JSON.stringify(counts)}`);
  }
}

function encodeOpenStreamReq(req) {
  openWindow([req.window_appends, req.window_bytes]);
  return Buffer.concat([
    putStr(req.topic),
    u32(req.range),
    u64(req.routes_version),
    u8(codeIn(CODECS, req.codec)),
    u32(req.window_appends),
    u32(req.window_bytes),
    putStr(req.producer_id),
    putStr(req.label),
  ]);
}

function decodeOpenStreamResp(payload) {
  const r = new Reader(payload);
  const resp = {
    stream_id: r.u32(),
    segment: r.u32(),
    window_appends: r.u32(),
    window_bytes: r.u32(),
    routes_version: r.num64(),
  };
  expectEnd(r);
  return resp;
}

// `batch` is a Buffer from encodeBatch, encoded once by the sender.
function encodeAppendReq(streamId, sequence, batch) {
  return Buffer.concat([u32(streamId), u64(sequence), batch]);
}

function encodeCloseStreamReq(streamId) {
  return u32(streamId);
}

function encodeOpenConsumeReq(req) {
  openWindow([req.window]);
  return Buffer.concat([
    putStr(req.topic),
    u32(req.range),
    u64(req.routes_version),
    putStart(req.start),
    u32(req.window),
    u32(req.max),
    u32(req.max_bytes),
    putAccept(req.accept),
  ]);
}

function decodeOpenConsumeResp(payload) {
  const r = new Reader(payload);
  const resp = { stream_id: r.u32(), position: readToken(r) };
  expectEnd(r);
  return resp;
}

// A read ack names the raw position read up to (a page's `ack`), as NorthGuard's read ack carries an offset.
function encodeConsumeAckReq(req) {
  return Buffer.concat([u32(req.stream_id), putPosition(req.position), u32(req.window)]);
}

function encodeFetchRangeReq(req) {
  return Buffer.concat([
    putStr(req.topic),
    u32(req.range),
    u64(req.routes_version),
    putStart(req.start),
    u32(req.max),
    u32(req.max_bytes),
    u32(req.wait_ms),
    putAccept(req.accept),
  ]);
}

// A page (fetch_range's answer, and the body of a records push): where the next page starts, as the token to
// resume from and commit (`next`) and as the raw position to ack with (`ack`), how many records at the front of the
// first batch the reader already had (`skip`), and its batches, still encoded: { base_offset, batch }. In layout
// 'stored' they are plain batches as the broker keeps them, the record at place i having the raw position
// [source, base_offset + i]; in 'positioned' each record has its own and base_offset is null. pageCount and pageEntries
// read either.
function readPage(r) {
  const page = {
    next: readToken(r),
    ack: readPosition(r),
    skip: r.u32(),
    backlog: r.num64(),
    expired: r.num64(),
    expired_exact: r.u8() === 1,
  };
  page.source = r.u16();
  page.layout = codeOf(PAGE_LAYOUTS, r.u8());
  const count = r.u16();
  page.batches = [];
  for (let i = 0; i < count; i++) {
    const baseOffset = page.layout === 'stored' ? r.num64() : null;
    page.batches.push({ base_offset: baseOffset, batch: readBatch(r) });
  }
  return page;
}

// How many records a page brings its reader, from the batch headers: nothing is inflated.
function pageCount(page) {
  const total = page.batches.reduce((sum, { batch }) => sum + batchHeader(batch).count, 0);
  return Math.max(0, total - page.skip);
}

// The records a page brings its reader, { position, record, tombstone } each, without the `skip` it already had. No
// batch may inflate past `maxInflatedBytes`.
function pageEntries(page, { maxInflatedBytes }) {
  const entries = page.batches.flatMap(({ base_offset: base, batch }) => {
    if (page.layout === 'positioned') return decodeBatch(batch, { maxInflatedBytes, layout: 'positioned' });
    return decodeBatch(batch, { maxInflatedBytes }).map((e, i) => ({ position: [page.source, base + i], ...e }));
  });
  return entries.slice(page.skip);
}

function decodePage(payload) {
  const r = new Reader(payload);
  const page = readPage(r);
  expectEnd(r);
  return page;
}

function decodePush(payload) {
  const r = new Reader(payload);
  const kind = codeOf(PUSH_KINDS, r.u8());
  const streamId = r.u32();
  let push;
  if (kind === 'append_ack') {
    push = {
      stream_id: streamId,
      // every sequence below this one has been answered (0 before the first answer)
      acked_sequence: r.num64(),
      window_appends: r.u32(),
      window_bytes: r.u32(),
      errors: r.list((x) => ({ sequence: x.num64(), reason: x.str() })),
    };
  } else if (kind === 'moved') {
    push = {
      stream_id: streamId,
      reason: r.str(),
      routes_version: r.num64(),
      targets: r.list((x) => ({ range: x.u32(), segment: readRouteSegment(x) })),
    };
  } else {
    push = { stream_id: streamId, ...readPage(r) };
  }
  expectEnd(r);
  return [kind, push];
}

function encodeJoinGroupReq(req) {
  return Buffer.concat([putStr(req.topic), putStr(req.group), putStr(req.member)]);
}

function encodeGroupHeartbeatReq(req) {
  return Buffer.concat([encodeJoinGroupReq(req), u64(req.generation)]);
}

// join_group and group_heartbeat both answer with the member's assignment.
function decodeAssignmentResp(payload) {
  const r = new Reader(payload);
  const resp = { generation: r.num64(), session_ms: r.u32(), ranges: r.list((x) => x.u32()) };
  expectEnd(r);
  return resp;
}

function encodeCommitOffsetsReq(req) {
  const positions = putList(req.positions, (p) => Buffer.concat([u32(p.range), putToken(p.position)]));
  return Buffer.concat([encodeJoinGroupReq(req), u64(req.generation), positions]);
}

// ---- batches (see Malachi.Wire.Batch) ----

// The smallest whole zstd frame: magic number (4), frame header descriptor (1), window descriptor or
// content size (1), block header (3).
const MIN_ZSTD_FRAME = 9;

// A record behind its flags byte (bit 0: a tombstone).
function flagged(entry) {
  return Buffer.concat([u8(entry.tombstone ? 1 : 0), encodeRecord(entry.record)]);
}

// A batch of { record, tombstone } entries for an append, or of { position, record, tombstone } ones as a
// consume carries them (layout 'positioned').
function encodeBatch(entries, codec, layout = 'plain') {
  if (layout === 'plain') return encodePlainBatch(entries, codec);
  const encoded = entries.map((entry) =>
    layout === 'plain' ? flagged(entry) : Buffer.concat([putPosition(entry.position), flagged(entry)]),
  );
  const inflated = Buffer.concat(encoded);
  const payload = codec === 'zstd' ? zlib.zstdCompressSync(inflated) : inflated;
  return Buffer.concat([u8(codeIn(CODECS, codec)), u32(entries.length), u32(inflated.length), u32(payload.length), payload]);
}

// A batch's header: codec (1), record count (4), inflated size (4), payload size (4).
const BATCH_HEADER_BYTES = 13;

// The plain layout, an append's, written once into one buffer behind room for its header: every record
// sent pays for this, so it copies each record once instead of once per field, per record and per batch.
function encodePlainBatch(entries, codec) {
  const code = codeIn(CODECS, codec);
  const parts = entries.map(({ record }) => recordPart(record));
  const inflatedSize = parts.reduce((acc, part) => acc + 1 + part.size, 0);
  const buf = Buffer.allocUnsafe(BATCH_HEADER_BYTES + inflatedSize);
  let off = BATCH_HEADER_BYTES;
  entries.forEach((entry, i) => {
    buf[off] = entry.tombstone ? 1 : 0;
    off = writeRecordPart(buf, off + 1, parts[i]);
  });
  const payload = codec === 'zstd' ? zlib.zstdCompressSync(buf.subarray(BATCH_HEADER_BYTES)) : null;
  const header = payload === null ? buf : Buffer.allocUnsafe(BATCH_HEADER_BYTES);
  header[0] = code;
  header.writeUInt32BE(entries.length, 1);
  header.writeUInt32BE(inflatedSize, 5);
  header.writeUInt32BE(payload === null ? inflatedSize : payload.length, 9);
  return payload === null ? buf : Buffer.concat([header, payload]);
}

// A batch's header, read without inflating it: its codec, record count, inflated size and payload size, as
// Malachi.Wire.Batch.split/1 reads it. What a producer counts against its byte window, and what a reader
// counts records by.
function batchHeader(batch) {
  const r = new Reader(batch);
  return { codec: codeOf(CODECS, r.u8()), count: r.u32(), inflated_size: r.u32(), size: r.u32() };
}

function readBatch(r) {
  const start = r.pos;
  r.u8();
  r.u32();
  r.u32();
  const size = r.u32();
  r.bytes(size);
  return r.buf.subarray(start, r.pos);
}

// A zstd payload inflated no further than its declared size, naming its errors as Malachi.Wire.Batch does.
// zlib reads only the first frame and ignores any bytes after it, which the server refuses; the server
// always compresses a batch into one frame, so a client reading its answers is only more lenient.
function inflateZstd(payload, inflatedSize) {
  try {
    // zlib refuses a maxOutputLength of 0, which an empty batch declares; any output past the declaration
    // makes the check after this refuse the batch all the same.
    return zlib.zstdDecompressSync(payload, { maxOutputLength: Math.max(inflatedSize, 1) });
  } catch (err) {
    if (err.code === 'ERR_BUFFER_TOO_LARGE') throw new Error(`batch_size_mismatch: inflates past ${inflatedSize}`);
    throw new Error(`malformed_batch: ${err.message}`);
  }
}

// The records of a batch, inflated no further than `maxInflatedBytes`.
function decodeBatch(batch, { maxInflatedBytes, layout = 'plain' }) {
  const r = new Reader(batch);
  const codec = codeOf(CODECS, r.u8());
  const count = r.u32();
  const inflatedSize = r.u32();
  const payload = r.bytes(r.u32());
  expectEnd(r);
  if (inflatedSize > maxInflatedBytes) throw new Error(`batch_too_large: ${inflatedSize} > ${maxInflatedBytes}`);
  if (codec === 'zstd' && payload.length < MIN_ZSTD_FRAME) throw new Error(`malformed_batch: ${payload.length} bytes`);
  const inflated = codec === 'zstd' ? inflateZstd(payload, inflatedSize) : payload;
  if (inflated.length !== inflatedSize) throw new Error(`batch_size_mismatch: ${inflated.length} != ${inflatedSize}`);
  const records = new Reader(inflated);
  const entries = [];
  for (let i = 0; i < count; i++) {
    const position = layout === 'plain' ? null : readPosition(records);
    const flags = records.u8();
    // Only bit 0 (a tombstone) is defined; a reserved bit is refused, as the server does.
    if (flags > 1) throw new Error(`malformed_batch: reserved flags ${flags}`);
    const tombstone = flags === 1;
    const record = decodeRecord(records);
    entries.push(layout === 'plain' ? { record, tombstone } : { position, record, tombstone });
  }
  expectEnd(records);
  return entries;
}

module.exports = {
  API,
  OK,
  ERROR,
  MAX_FRAME_BYTES,
  encodeFrame,
  decodeFrame,
  encodeRequest,
  decodeResponse,
  encodeAuthReq,
  decodeString,
  encodeCreateTopicReq,
  encodeLeaveGroupReq,
  encodeCreateUserReq,
  encodeDeleteUserReq,
  encodeChangePasswordReq,
  decodeListUsersResp,
  encodeSetRoleReq,
  decodeListUsersWithRolesResp,
  encodeAclReq,
  encodeListAclsReq,
  decodeListAclsResp,
  POLICY_FIELDS,
  encodeDefinePolicyReq,
  encodeDeletePolicyReq,
  encodeListPoliciesReq,
  decodeListPoliciesResp,
  encodeBindTopicPolicyReq,
  encodeGetTopicPolicyReq,
  decodeTopicPolicyResp,
  encodeClusterStateReq,
  decodeClusterStateResp,
  encodeTopicRoutesReq,
  decodeTopicRoutesResp,
  encodeOpenStreamReq,
  decodeOpenStreamResp,
  encodeAppendReq,
  encodeCloseStreamReq,
  encodeOpenConsumeReq,
  decodeOpenConsumeResp,
  encodeConsumeAckReq,
  encodeFetchRangeReq,
  decodePage,
  pageCount,
  pageEntries,
  decodePush,
  encodeJoinGroupReq,
  encodeGroupHeartbeatReq,
  decodeAssignmentResp,
  encodeCommitOffsetsReq,
  comparePositions,
  encodeBatch,
  decodeBatch,
  batchHeader,
};

// Self-test: `node scripts/lib/wire.js`. No server needed. Guards the frame-length cap against
// regression, the same way loadtest.js self-tests its histogram.
if (require.main === module) {
  const assert = require('assert');

  // A declared length past the cap throws before any buffering, so the client cannot be driven to OOM by
  // a server-controlled length. The buffer here is tiny; the point is the length field, not the payload.
  const oversized = Buffer.alloc(4);
  oversized.writeUInt32BE(MAX_FRAME_BYTES + 1, 0);
  assert.throws(() => decodeFrame(oversized), /frame_too_large/, 'oversized frame must be rejected');

  // A length exactly at the cap, still incomplete, returns null (wait for more) rather than throwing.
  const atCap = Buffer.alloc(4);
  atCap.writeUInt32BE(MAX_FRAME_BYTES, 0);
  assert.strictEqual(decodeFrame(atCap), null, 'a frame at the cap is accepted (pending more bytes)');

  // A normal frame still round-trips.
  const body = Buffer.from('hello');
  const framed = encodeFrame(body);
  const decoded = decodeFrame(framed);
  assert.ok(decoded && decoded.body.equals(body), 'a normal frame decodes unchanged');

  // Two tokens of one topic and issuer order as their positions do; any other pair is incomparable. The
  // tokens are written out by hand, as a broker mints them: version 1, crc32('orders'), issuer, source,
  // offset.
  const token = (issuer, source, offset) =>
    Buffer.concat([Buffer.from([1]), u32(3845127662), u32(issuer), u16(source), u64(offset)]).toString('hex');
  assert.strictEqual(comparePositions(token(3, 0, 5), token(3, 0, 6)), 'lt');
  assert.strictEqual(comparePositions(token(3, 1, 0), token(3, 0, 2 ** 40)), 'gt', 'the source orders first');
  assert.strictEqual(comparePositions(token(3, 0, 256), token(3, 0, 255)), 'gt', 'as numbers, not as digits');
  assert.strictEqual(comparePositions(token(3, 2, 9), token(3, 2, 9)), 'eq');
  assert.strictEqual(comparePositions(token(3, 0, 10), token(3, 1, 0)), 'lt', 'one source ends, the next starts: still lt');
  assert.strictEqual(comparePositions(token(3, 0, 5), token(4, 0, 5)), 'incomparable', 'another issuer');
  const otherTopic = '01' + 'ffffffff' + token(3, 0, 5).slice(10);
  assert.strictEqual(comparePositions(token(3, 0, 5), otherTopic), 'incomparable', 'another topic');
  const v2 = '02' + token(3, 0, 5).slice(2);
  assert.strictEqual(comparePositions(v2, v2), 'incomparable', 'another version');
  for (const bad of [token(3, 0, 5).slice(0, 36), token(3, 0, 5) + '00', token(3, 0, 5).toUpperCase(), null, [0, 5]]) {
    assert.strictEqual(comparePositions(bad, token(3, 0, 5)), 'incomparable', `not a token: ${JSON.stringify(bad)}`);
  }

  console.log('wire.js self-test passed');
}
