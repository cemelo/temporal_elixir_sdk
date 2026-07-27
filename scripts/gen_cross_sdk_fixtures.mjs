#!/usr/bin/env node
//
// Regenerates the cross-SDK wire fixtures under
// apps/temporal_common/test/fixtures/cross_sdk/.
//
//     node scripts/gen_cross_sdk_fixtures.mjs
//
// Why this exists
// ---------------
// Several defects in this SDK were wire-format incompatibilities that no test could catch,
// because every suite round-tripped this SDK against itself: a Nexus operation token that no
// other SDK would accept, a trace header shaped so no peer could read it, search-attribute
// deletes the server ignored. Each of those passed its own tests and was found only by reading
// another SDK's source.
//
// These fixtures are the systematic version of that reading. They encode the payload shapes the
// cross-SDK protocol defines, and the tests assert both directions: this SDK can *read* what a
// peer writes, and *writes* the same bytes a peer would. The encode direction is the one that
// matters most -- a decoder can be sloppy and still pass, an encoder cannot.
//
// The shapes below are the protocol's, not any one SDK's: `json/plain` is JSON.stringify of the
// value, `binary/null` carries no data, `binary/plain` carries raw bytes. That is why this script
// does not need the TypeScript SDK installed. Where a format *is* SDK-specific -- the Nexus
// operation token, Nexus links -- the fixture is pinned inline in the test that uses it, next to
// a citation of the TypeScript source it came from.
//
// Committed output, so CI needs no Node toolchain.

import { writeFileSync } from "node:fs";
import { Buffer } from "node:buffer";

const b64 = (s) => Buffer.from(s).toString("base64");
const rawB64 = (buf) => buf.toString("base64");

const json = (value) => ({
  metadata: { encoding: b64("json/plain") },
  data: b64(JSON.stringify(value)),
});

const records = [
  { name: "json_null", encoding: "json/plain", payload: json(null), value: null },
  { name: "json_true", encoding: "json/plain", payload: json(true), value: true },
  { name: "json_zero", encoding: "json/plain", payload: json(0), value: 0 },
  { name: "json_negative", encoding: "json/plain", payload: json(-1), value: -1 },
  { name: "json_float", encoding: "json/plain", payload: json(1.5), value: 1.5 },
  { name: "json_string", encoding: "json/plain", payload: json("hello"), value: "hello" },
  { name: "json_unicode", encoding: "json/plain", payload: json("unicode ✓"), value: "unicode ✓" },
  { name: "json_empty_string", encoding: "json/plain", payload: json(""), value: "" },
  { name: "json_empty_list", encoding: "json/plain", payload: json([]), value: [] },
  { name: "json_empty_map", encoding: "json/plain", payload: json({}), value: {} },
  {
    name: "json_nested",
    encoding: "json/plain",
    payload: json({ a: [1, { b: 2 }] }),
    value: { a: [1, { b: 2 }] },
  },
  // The JSON-number boundary, where SDKs genuinely differ.
  {
    name: "json_large_int",
    encoding: "json/plain",
    payload: json(9007199254740991),
    value: 9007199254740991,
  },
  {
    name: "binary_null",
    encoding: "binary/null",
    payload: { metadata: { encoding: b64("binary/null") }, data: "" },
    value: null,
  },
  {
    name: "binary_plain",
    encoding: "binary/plain",
    payload: {
      metadata: { encoding: b64("binary/plain") },
      data: rawB64(Buffer.from([0xff, 0x00, 0x01])),
    },
    value: { __bytes__: [255, 0, 1] },
  },
];

writeFileSync(
  new URL("../apps/temporal_common/test/fixtures/cross_sdk/payloads.json", import.meta.url),
  JSON.stringify(records, null, 2) + "\n"
);

console.log(`wrote ${records.length} payload fixtures`);
