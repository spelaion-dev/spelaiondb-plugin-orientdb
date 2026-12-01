# SpelaionDB's OrientDB plugin — rules for agents

OrientDB for [SpelaionDB](https://github.com/spelaion-dev/spelaiondb): the engine's driver, and
a small program that serves it to SpelaionDB over its plugin protocol. Apache-2.0.

**All the code is written by an agent and nobody reviews it line by line**: the compiler, the
tests and CI are the only reviewer. Write accordingly. SpelaionDB's own `AGENTS.md` and its
ADRs rule here too (above all ADR-041, ADR-042 and ADR-056, and `docs/plugin-protocol.md`); this
file says only what is different in this repository.

## Map
- `src/lib.rs`: the driver. It implements `Driver` and `Connection` of `spelaion-driver-api`
  (SpelaionDB's ADR-005). Each session is an actor (a tokio task) its requests go through, one
  at a time. The explorer: the connection's one database is the one schema, its classes the
  objects (a vertex class is a `node_label`, an edge class a `relationship_type`, any other a
  `collection`), read from `metadata:schema`; OrientDB's own classes are left out.
- `src/http.rs`: the HTTP/1.1 connection, opened by the plugin itself to `connect_addr` when it
  is given (the local end of SpelaionDB's tunnel or proxy), never through a system proxy. HTTP
  Basic on every request; the server's `OSESSIONID` cookie is never sent back.
- `src/tls.rs`: libpq's TLS modes over rustls (ring). No client certificate.
- `src/result.rs`: the server's JSON records as Arrow columns. **Nothing is rounded**: numbers
  keep the server's text (`serde_json`'s `arbitrary_precision`), a DECIMAL is exact text, and a
  column whose values mix types is JSON, never a column that changes type.
- `src/bin/spelaiondb-plugin-orientdb.rs`: the program.
- `tests/orientdb.rs`: the type zoo, statements as written, blocks, errors, batches, the
  explorer, logins, `prefer` and TLS against a real server. **A new type is added there
  first.** `tests/conformance.rs`: SpelaionDB's conformance set (its cancel check skipped), and
  `plugin.toml` checked against the program.
- `testing/compose.yaml` and `ci/services.sh`: OrientDB 3.2.58 (by digest) in 768 MB, its
  database created by the health check, and an HTTPS proxy in front of it (`testing/gen-keys.sh`
  makes its test keys).

## What OrientDB's HTTP API does, and what this plugin does about it
Each was found against the server; `tests/orientdb.rs` checks the ones a change could break.
- **A body sent as a form is URL-decoded by the server**: `+` becomes a space and `%41` an `A`,
  so the server would run another statement than the one SpelaionDB's core checked. Every body
  is sent as `application/json`, which the server reads as it is
  (`a_statement_reaches_the_server_as_it_was_written`). Never change the content type.
- **The `sql` language runs one statement per request** and refuses a second one with a parse
  error; nothing of the request runs. The plugin never splits: SpelaionDB's core does.
- **Each request opens the database and closes it**: a transaction cannot span two requests.
  The core refuses `BEGIN`, `COMMIT` and `ROLLBACK` on their own; a script block (`IF (…) { … }`)
  is one statement and runs in one request, with its transaction.
- **There is no cursor and no cancel**: a whole result comes in one answer (bounded by
  `MAX_BODY`), and `Capabilities::cancel` is false.
- **The plain listener does not answer a TLS client hello** (it waits about 16 seconds), so
  `prefer` gives up on TLS after `PREFER_WITHIN` and remembers per server what it found.
- **Types**: a record's `@fieldTypes` names the types JSON cannot carry (`t` datetime, `l`
  long, `c` decimal, `x` link…); a projection's row has none, and its values are typed from
  their JSON. Dates come as the server writes them, in its own time zone, without a zone.

## A plugin is the wire, not the rules
SpelaionDB's core splits, classifies and guards statements, keeps secrets, opens tunnels and
writes the audit (ADR-041 there). This plugin connects, runs what it is sent and introspects.
So, and these are not negotiable (`docs/plugin-protocol.md` in SpelaionDB's repository, "What a
plugin must never do"):

- **Standard output is the protocol and nothing else.** Never `println!`. What must be said
  goes to standard error, a line at a time.
- **The password arrives in `connect` and is written nowhere**: not to a log, an error, a
  file or the environment. Every error has it, and the header it travels in, taken out.
- **It runs what it is sent.** It never decides whether a statement is a read, and never changes
  one, not even its encoding.
- **Nothing is run again** after a connection is lost: a request lost on the way is an error.
- **It ends when its standard input closes** (the SDK does this).
- It reads no configuration file, keychain or store of SpelaionDB's, and opens no tunnel: it
  connects to `connect_addr` when it is given one.
- **Nothing it runs on its own reads a class's records**: the explorer reads `metadata:schema`
  only, and asks for no count.

## The contract comes from SpelaionDB, by tag
`spelaion-driver-api`, `spelaion-plugin-sdk` and, for the tests, `spelaion-plugin-host` are git
dependencies on a tag of SpelaionDB's repository (`plugin-sdk-vX.Y.Z`), all on the same tag.

- **A protocol change is made there first** (the new version, with its tests), then here: move
  the tag, adapt, release. SpelaionDB then moves its pin.
- Arrow must stay the version SpelaionDB uses: batches cross between the two unchanged.
- `plugin.toml`'s `protocol` is what the SDK of that tag speaks; `tests/conformance.rs` fails
  if they differ.

## Releases
Pushing a tag `vX.Y.Z` (the version in `Cargo.toml`) runs the release every plugin shares (the
template's repository, called by commit): the four platforms, each archive with its SHA-256,
and notes that carry the pin in the form SpelaionDB's `plugins.toml` wants. **Nothing is signed
and no secret lives here**: a release reaches users only when SpelaionDB's repository pins its
hashes in a pull request of its own, whose CI runs SpelaionDB's tests through that exact build
(ADR-042 there).

## Branches
`main` is protected: it changes only through pull requests whose CI is green, and cannot be
force-pushed or deleted. A pull request that touches a file in `.github/CODEOWNERS` waits for an
owner. The work is tracked in SpelaionDB's tracker (Plane, project `SDB`): write the item's
identifier in the pull request's description, never in a commit subject.

## Before calling something done
- `cargo fmt --all`, `cargo clippy --all-targets -- -D warnings`.
- The tests against a real server (without the variables they are skipped, and that does
  **not** count as tested): `ci/services.sh`, then
  `SPELAION_TEST_ORIENTDB=127.0.0.1:12480 SPELAION_TEST_ORIENTDB_TLS=127.0.0.1:12443 cargo test`.
- `cargo deny check` if dependencies change.
- A change to how values are laid out is checked against SpelaionDB too: build this program
  and run SpelaionDB's tests through it (`SPELAION_DEV_PLUGIN_ORIENTDB=<this program>` with a
  development build there).
