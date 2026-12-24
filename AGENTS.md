# AI Contributor Guide: xml2arrow

> **This is the canonical AI/agent guide.** `CLAUDE.md`, `GEMINI.md` and
> `.github/copilot-instructions.md` are thin pointers to this file — edit
> **this file only**, never the pointers, so all AI tools stay in sync.

## Project Overview

- **Crate:** `xml2arrow` converts XML documents to Apache Arrow `RecordBatch`es
  in a single streaming pass.
- **Stack:** Rust (edition 2024), `quick-xml` (event parsing), `arrow`
  (columnar builders), optional `pyo3` (the Python bindings live in a separate
  repo, `xml2arrow-python`, but share the error mapping in this crate).
- **Configuration:** a YAML-driven `Config` maps XML paths to Arrow tables and
  fields.

**Core philosophy:**
- **Allocation-free hot path:** the event loop must not allocate.
- **O(1) lookups:** integer `NodeId` indexing — never path matching during
  parsing.
- **Correctness over cleverness:** silent data corruption is the worst
  failure mode; prefer a structured error over a guessed value.

## Architecture & Data Flow

The converter operates in phases:

1. **Setup (allocations allowed):** `Config` is validated (`config.rs`), then
   `lower_v1.rs` turns it into a `Plan` (`plan.rs`): a tree of the configured
   paths in which every node lists what to do when its element opens, holds
   text or closes. Which table a value belongs to and which element ends a row
   are settled here, not while parsing. `Parser` owns the plan so it can be
   reused across many documents ("compile once, parse many").
2. **Streaming (hot path — no allocations):** two event loops in
   `xml_parser.rs` — `process_xml_events` (buffered readers) and
   `process_xml_events_slice` (zero-copy over `&[u8]`) — both delegate to
   `handle_event`, which is written once and passes each event to the `Engine`
   (`engine.rs`). The engine knows neither quick-xml nor the config format: it
   keeps its place in the tree with a stack of node IDs and does what the node
   says. Inside an unconfigured element nothing is looked up. Text/CDATA bytes
   are appended to the `Column` (`columns.rs`) raw; UTF-8 validation happens once per row per Utf8
   field, not per event.
3. **Finalization:** `Engine::finish` drains the columns into one
   `RecordBatch` per table, returned as an ordered `IndexMap`.

A `Session` (`session.rs`) runs many documents through one engine, between
`Engine::begin_document` and `end_document` or `undo_document`. Arrow builders
cannot drop rows, so undoing closes them and sets the earlier rows aside
(`Kept` in `columns.rs`). A document that parses pays nothing for that; keep it
that way.

**Row semantics (load-bearing):** a row of table T is finalized when a
*configured* (in the path tree) direct child element of T's `xml_path` closes.
Unknown elements never delimit rows. Parent-link `levels` columns are labels
for the index columns; their values come from ancestor tables' row counters.

## Critical Rules (MUST follow)

### 1. Hot-path performance
Inside `process_xml_events`, `process_xml_events_slice`, `handle_event`, and
`Engine::{open, text, close, end_row}`:
- **NEVER** clone a `String`/`Vec` or allocate, except appends into Arrow builders.
- **NEVER** look anything up by string, other than an element or attribute name
  among the children of the current node; use `NodeId` and column indexing.
- **NEVER** decide per event what a config already settles; decide it in
  `lower_v1.rs` or `lower_v2.rs` and put the answer on the node.
- Reuse buffers (`Column::value`, `Column::held_whitespace`).
- Keep `handle_event` small: rare arms and error construction go into
  `#[inline(never)]` / `#[cold]` helpers (see `handle_general_ref`,
  `Engine::duplicate_value`). Code-size growth here has caused >10% regressions
  from lost inlining even when the added work was trivial.

### 2. Error handling
- Use the structured `Error` / `ParseKind` / `ConfigIssue` enums in
  `errors.rs` — never stringly-typed errors. `Display` output is a stability
  surface; don't reword existing messages casually.
- Adding an `Error` variant? You **MUST** update `From<Error> for PyErr`
  (under `#[cfg(feature = "python")]`) and the `exhaustiveness_guard` +
  `sample_of_each_variant` tests in `errors.rs`. The compile-time guard is
  load-bearing: CI only *clippy-checks* the python feature, it does not run
  python-feature tests.

### 3. Behavioral contracts (pinned by tests — do not "fix" these)
- Missing non-nullable **Utf8** yields `""`; missing non-nullable
  numerics/booleans raise `MissingRequiredField`. Intentional asymmetry.
- A *present but empty* element (`<v></v>`, `<v/>`, empty CDATA) is `""` for
  a Utf8 field even when nullable — null means *absent*. Tracked by
  `Column::present`, kept separate from `has_value` so the duplicate
  guard still allows `<v/><v>2</v>`. Numerics/booleans: empty stays missing.
- A repeated value-bearing occurrence of a field's element in one row raises
  `ParseKind::DuplicateValue` (never concatenate). A value-less repeat
  (`<v/><v>2</v>`) is fine. The same holds for attributes, on a repeated element
  or as `id` and `x:id` on one.
- A namespace declaration (`xmlns:id="..."`) is not an attribute, unless
  `strip_namespaces` is off and a path names it in full.
- Character references (`&#66;`) are resolved; an unresolvable entity in a
  captured field raises `ParseKind::UnresolvedEntity`; entities outside
  captured fields are ignored.
- Attribute values get XML 1.0 normalization (tab/CR/LF → space) and entity
  decoding; element text is taken raw (spec-required difference).
- `trim_text` trims the assembled value, never the pieces the reader delivers it
  in, and never whitespace written as CDATA or a character reference. Do not
  hand the option to quick-xml: it trims per event, which drops the spaces in
  `x &amp; y`.
- In a `Session`, the tables equal those of the documents that parse on their
  own, joined in order. A document that fails leaves nothing behind, whatever
  the error, and still uses up its number. `error_on_unmatched_fields` is about
  all documents together.
- With `validate_attributes: false`, the very same attribute written twice on
  one element concatenates — a documented trusted-input trade-off.
- Boolean parsing trims whitespace and accepts `true/false/1/0/yes/no/on/off/t/f/y/n`
  case-insensitively; numeric parsing does not trim (that's `trim_text`'s job).
- Tables with an empty `fields` list are structural only and excluded from
  the output map; index columns are named `<level>` (angle brackets included).

## Public API & Compatibility

Treat `src/lib.rs` re-exports as the public API; avoid breaking changes:
`parse_xml`, `parse_xml_slice`, `Parser`, `Session`, `SessionOptions`, `Config`, `ConfigBuilder`,
`TableConfig`, `TableConfigBuilder`, `FieldConfig`, `FieldConfigBuilder`,
`ParserOptions`, `DType`, `Lint`, `Error`, `Result`, the module `tools`, and the
`config_from_yaml!` macro.

`Config`, `TableConfig`, `FieldConfig`, `ParserOptions` and `DType` are
`#[non_exhaustive]`, so a new config key, parser option or data type is an
additive change. Keep it that way: a new public config type is
`#[non_exhaustive]` from the start, and anything a user must construct gets a
builder or a `Default`. Tests and doc examples outside the crate construct
configs through the builders, which is what proves they are sufficient.

`parse_xml`, `parse_xml_slice` and `Parser::parse_streaming` are deprecated and
stay until 1.0. Use `Parser` in new code, tests, benches and examples.

`TableConfig::xml_path` and `FieldConfig::xml_path` are `Option<String>` so a
later config format can spell them with another key. Read them through
`TableConfig::scope()` and `FieldConfig::path()`, never the field directly;
`Config::validate` is what rejects a `None`.

## Testing Conventions

- Parsing behavior is tested in `src/xml_parser.rs` `mod tests` using the
  `parse(xml, yaml)` helper, `config_from_yaml!`, and the
  `assert_array_values!` family of macros. Use `rstest` for parameterized cases.
- `tests/integration_tests.rs` covers file-based concerns (encodings, BOM,
  YAML config files, `Parser` reuse) **plus a "bug reproductions" section —
  every bug fix adds an end-to-end repro there** in addition to unit tests.
- Config validation tests live in `src/config.rs`; error-mapping tests in
  `src/errors.rs`.
- `tests/config_v2.rs` covers loading version 2 configs, and runs the examples in
  `docs/config-v2.md`, which is the reference for users: a change to the format
  changes it too.
- `tests/random_corpus.rs` holds 2,000 generated configs to recorded outcomes,
  error text included. A change there is a change in behavior: re-record it
  (see its module docs) only if that is the intent. It also holds sessions to
  separate parses of the same documents.
- `tests/sessions.rs` covers what is specific to `Session`.
- The full suite runs in seconds — run it often.

## Performance Verification (required when touching the parser)

```bash
# 1. Save a baseline from the UNCHANGED code (git stash if needed):
cargo bench --bench parse_benchmark -- --save-baseline before 'parse_(tiny|small|wide_fanout)'
# 2. Apply changes, then compare:
cargo bench --bench parse_benchmark -- --baseline before 'parse_(tiny|small|wide_fanout)'
```

- `parse_tiny` isolates per-parse setup cost (validation + building the plan);
  `parse_small`/`medium`/`large`/`xlarge` are realistic sensor documents;
  `parse_wide_fanout` stresses per-element-open work (24 sibling fields).
- **Beware machine drift:** baselines go stale within an hour on a laptop.
  If results look bad, re-bench the *unchanged* code against its own baseline
  first — a few percent of "regression" is often thermal noise. CI runs
  CodSpeed for authoritative numbers.

## Common Workflows

### Adding a new data type (e.g. `Date32`)
1. Add the variant to `DType` in `config.rs` and its `as_arrow_type` arm.
2. In `columns.rs`: add a `Values` variant, plus the arms the compiler asks for.
3. Add the byte-slice → value conversion in `Values::append`.
4. If scale/offset should (not) apply, update `FieldConfig::validate`.
5. Tests: parse + null/missing + overflow cases in `xml_parser.rs`, and the
   `as_arrow_type` conversion test in `config.rs`. Update the README's
   supported-types list.

### Modifying configuration logic
1. Change the struct in `config.rs`.
2. **Crucial:** extend `Config::validate()` (and add a `ConfigIssue` variant
   with a `Display` arm for new failure modes) — invalid configs must fail
   loudly at load, not silently at parse.
3. Add validation tests; check YAML round-trip still passes; update the
   README's config schema block.

## Repository Map

- `src/lib.rs` — public re-exports (the API surface).
- `src/config.rs` — YAML config structs; **all validation lives here**.
- `src/lint.rs` — advisory findings (`Config::lint`, `Parser::warnings`). A lint
  never changes behavior, and each one is a claim about the engine: pair it
  with a test in `tests/integration_tests.rs` that holds the claim against a
  real parse.
- `src/migrate.rs` — a version 1 config, as a version 2 file. Its tests convert
  every config of the random corpus and compare the output, so a change to the
  rules of either version shows there.
- `src/tools.rs` — the public side of `migrate`, `describe`, `check` and `diff`. Its
  results are opaque and give text, so what is behind them can change.
- `src/describe.rs` — what elements, attributes and values a document has.
- `src/check.rs` — which paths of a version 2 config find nothing in a document,
  and what was probably meant.
- `src/diff.rs` — how the output of two configs differs on one document.
- `src/plan.rs` — the compiled form of a config: path tree, tables, columns.
- `src/lower_v1.rs` — the version 1 config rules, as a plan. **The only module
  that knows them.**
- `src/mapping.rs`, `src/mapping/` — version 2 of the config format: reads a file
  and checks it. **All version 2 validation lives here**, in `check.rs`.
- `schema/config-v2-preview.json` — the JSON Schema for editors, written by hand. A
  new key, type or word goes in there too: `src/mapping/schema.rs` compares it with
  the loader, on every config that other tests load.
- `src/lower_v2.rs` — a checked version 2 file, as a plan.
  `src/lower_v2/paths.rs` makes one state machine of all its paths, so that an
  element is one lookup with wildcards too. `src/lower_v2/oracle.rs` holds the
  engine against a second, simple implementation of the rules on random configs; after a change to them, run it with a few dozen values of
  `ORACLE_SEED`.
- `src/engine/extras.rs`, `src/engine/cell.rs` — what only some version 2 configs
  need from the engine: rows inside each other, more than one value for a column,
  conditions on attributes, namespaces. A plan asks for them with `Plan::extras`.
  The event loop is compiled a second time with them (`EXTRAS`), so that all other
  configs, of either version, do not pay for them. Performance critical.
- `src/engine/namespaces.rs` — which prefix stands for which namespace of the
  config at this point in the document. Not asked for if no path names one.
- `src/times.rs` — text to dates and times, strictly as XML Schema writes them.
- `src/engine.rs` — follows a plan through a document; rows, index columns,
  batches. Performance critical.
- `src/columns.rs` — value buffers, conversion, Arrow builders. Performance critical.
- `src/xml_parser.rs` — `Parser`, event loops, `BatchStream`. Performance critical.
- `src/session.rs` — `Session`: many documents in one set of tables.
- `src/errors.rs` — structured errors + Python exception mapping.
- `tests/` — integration tests (`common/` has shared macros/helpers).
- `benches/parse_benchmark.rs` — criterion/CodSpeed benchmarks.
- `examples/profile_large.rs` — profiling target for large documents.

## Commands & Pre-Finish Checklist

```bash
cargo test                                  # full suite incl. doctests
cargo fmt --check                           # CI-enforced
cargo clippy -- -D warnings                 # CI-enforced
cargo clippy --features python -- -D warnings   # CI-enforced
cargo check --features python               # python bindings still compile
```

Before declaring work done:
1. All of the above pass.
2. Parser touched? Benchmark comparison done (see above).
3. `Error`/`ConfigIssue` touched? PyErr mapping + guard tests updated.
4. Bug fix? Repro added to `tests/integration_tests.rs`.
5. Public API touched? Doc examples still compile (doctests run in `cargo test`).

## Code Style: Literate Programming

Code is a document for human logic verification:

1. **Document the "why", not the "how".** No syntax narration; explain intent,
   XML quirks, Arrow constraints, and performance reasoning at the site.
2. **Top-down narrative:** public API → coordination → helpers, with section
   headers (e.g. `// --- Event loop implementations ---`) in long files.
3. **Inline context over external docs** — reasoning lives next to the code.
4. **Strategic abstraction:** extract a function only when reused, a genuinely
   independent unit, or it simplifies the caller's narrative. No sprawl of
   single-use micro-functions — but *do* outline cold/error paths from hot
   functions (that's performance, not style).
5. **No generic `utils.rs`.** A helper used by one module stays private in it.
6. **Every public item is documented.** `#![warn(missing_docs)]` is on and CI's
   `-D warnings` promotes it, so a new public field, variant or function needs
   a doc comment to merge.

## Git & PR Conventions

- Conventional commit prefixes, matching history: `fix:`, `feat:`, `perf:`,
  `docs:`, `chore:`.
- Keep commits source-focused: no unrelated `Cargo.lock` churn, no editor or
  AI-tool artifacts, and no `Co-Authored-By` trailers.
- Never commit directly to `main`; work on a branch and let CI (fmt, clippy,
  tests on Linux/macOS/Windows, CodSpeed) pass before merge.
