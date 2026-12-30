import { test } from "node:test";
import assert from "node:assert/strict";
import { safeNext } from "./redirect.ts";

test("paths on this site are followed", () => {
  assert.equal(safeNext("/booking?id=1"), "/booking?id=1");
  assert.equal(safeNext("/event?id=2#buy"), "/event?id=2#buy");
  assert.equal(safeNext("/"), "/");
});

test("nothing, or something that is not a path, goes home", () => {
  assert.equal(safeNext(null), "/");
  assert.equal(safeNext(""), "/");
  assert.equal(safeNext("booking"), "/");
  assert.equal(safeNext("https://evil.example/"), "/");
  assert.equal(safeNext("javascript:alert(1)"), "/");
});

// P69: these all start with one slash, and a browser still takes them to
// another site.
test("another site is never followed, however the link is written", () => {
  const backslash = String.fromCharCode(92);
  for (const next of [
    "//evil.example",
    "/" + backslash + "evil.example",
    "/" + backslash + backslash + "evil.example",
    "/\t/evil.example",
    "/\n/evil.example",
    "/\r/evil.example",
  ]) {
    assert.equal(safeNext(next), "/", JSON.stringify(next));
  }
});

test("dot segments stay on this site", () => {
  assert.equal(safeNext("/../booking?id=1"), "/booking?id=1");
  assert.equal(safeNext("/%2F%2Fevil.example"), "/%2F%2Fevil.example");
});
