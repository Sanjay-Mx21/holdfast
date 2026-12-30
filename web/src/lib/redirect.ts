// Where to send a buyer after sign-in. The page that sent them to sign in
// passes its own path as ?next=, and anyone can craft that link, so only a
// path on this site is followed (P69).

// A base no real page has: resolving against it shows where a browser
// would go, without needing window during the static build.
const BASE = "https://holdfast.invalid";

/**
 * safeNext returns next if it stays on this site, as a path with its query
 * and fragment, and "/" otherwise. It resolves next the way a browser does,
 * so tricks that pass a "starts with one slash" test still leave the site:
 * "/\evil.example" (browsers read the backslash as a slash) and
 * "/\t/evil.example" (they drop tabs and newlines) both mean
 * https://evil.example/.
 */
export function safeNext(next: string | null): string {
  if (!next || !next.startsWith("/")) return "/";
  let u: URL;
  try {
    u = new URL(next, BASE);
  } catch {
    return "/";
  }
  return u.origin === BASE ? u.pathname + u.search + u.hash : "/";
}
