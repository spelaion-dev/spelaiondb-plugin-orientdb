# spelaiondb-plugin-orientdb

OrientDB for [SpelaionDB](https://github.com/spelaion-dev/spelaiondb), the desktop database
client: the engine's driver, served to SpelaionDB as a plugin.

SpelaionDB's engines are programs it starts and talks to over their standard input and output
(its ADR-041). This is the one for OrientDB. It is built here, in its own repository, and
SpelaionDB pins by hash the exact release it was tested with (its ADR-042): you do not install
this by hand, it comes with SpelaionDB.

- **Protocol:** [SpelaionDB's plugin protocol](https://github.com/spelaion-dev/spelaiondb/blob/dev/docs/plugin-protocol.md),
  version 1.4. Experimental until SpelaionDB 1.0.
- **Engine:** `orientdb`, OrientDB 3.2, through the server's HTTP API (port 2480). OrientDB's
  SQL is read, split and guarded by SpelaionDB's core; this plugin runs each statement as it is
  given, one per request, in the connection's database. The explorer lists the database's
  classes: vertex classes, edge classes and the others.
- **Not here:** Gremlin; transactions that span statements (each statement is a request of its
  own; a script block such as `IF (true) { BEGIN; …; COMMIT; }` is one statement); cancelling a
  running statement; client certificates. OrientDB's binary protocol (2424) is not used: no
  maintained Rust client speaks it.
- **License:** Apache-2.0.

## Working on it

```bash
ci/services.sh
```

starts the test servers (OrientDB 3.2.58 in Docker, and the same behind a TLS proxy), and

```bash
SPELAION_TEST_ORIENTDB=127.0.0.1:12480 SPELAION_TEST_ORIENTDB_TLS=127.0.0.1:12443 cargo test
```

runs the type zoo, the explorer, TLS and the protocol's conformance set against this plugin's
own program. Without the variables the tests that need the server are skipped, which does not
count as tested.

To try a build with SpelaionDB, point a development build of it at the program
(`SPELAION_DEV_PLUGIN_ORIENTDB=/path/to/target/debug/spelaiondb-plugin-orientdb`, in
SpelaionDB's repository; a release build ignores that variable).

`AGENTS.md` has the rules. Reports and questions go to
[SpelaionDB's issues](https://github.com/spelaion-dev/spelaiondb/issues).
