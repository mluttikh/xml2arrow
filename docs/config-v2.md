# Version 2 of the configuration format

> **This is a preview.** The format may still change in a release before it is
> final. That is why a file has to say `version: 2-preview`: a release with other
> rules will refuse it, and never read it differently without telling you.
> [Version 1](../README.md#1-write-a-configuration-file) keeps working and is not
> deprecated.

`Parser::from_yaml_file` and `Parser::from_yaml_str` load files of both versions.
After that there is no difference: every way to parse works for both.

```rust
let parser = Parser::from_yaml_file("config.yaml")?;
let tables = parser.parse_slice(xml)?;
```

If something is wrong with a file, it does not load, and the error lists every
problem at once.

## The idea

For every table you say which elements are its rows. For every column you say
where its value comes from. Nothing else is implied: no hidden columns, and no
rule that depends on how tables nest.

```yaml
version: 2-preview
tables:
  stations:
    rows: /report/station
    columns:
      station_id: {key: stations}
      code:       "@id"
      name:       {path: name, nullable: true}

  readings:
    rows: /report/station/readings/reading
    columns:
      station_id: {key: stations}
      time:       {path: "@time", type: timestamp(ms)}
      value:      {path: value, type: float64, nullable: true}
      unit:       ../@unit
```

```xml
<report>
  <station id="S1">
    <name>North</name>
    <readings unit="hPa">
      <reading time="2026-01-01T08:00:00Z"><value>1.5</value></reading>
      <reading time="2026-01-01T09:00:00Z"/>
    </readings>
  </station>
  <station id="S2">
    <readings unit="K">
      <reading time="2026-01-01T08:00:00Z"><value>3.0</value></reading>
    </readings>
  </station>
</report>
```

`stations`

| station_id | code | name |
|---|---|---|
| 0 | S1 | North |
| 1 | S2 | null |

`readings`

| station_id | time | value | unit |
|---|---|---|---|
| 0 | 2026-01-01T08:00:00Z | 1.5 | hPa |
| 0 | 2026-01-01T09:00:00Z | null | hPa |
| 1 | 2026-01-01T08:00:00Z | 3.0 | K |

## The file

| Key | | Meaning |
|---|---|---|
| `version` | required | `2-preview` during the preview, `2` once the format is final |
| `tables` | required | Table name → table. At least one |
| `defaults` | optional | Column settings for the whole file, see [Defaults](#defaults) |
| `options` | optional | How to read the document, see [Options](#options) |
| `metadata` | optional | Your own data, such as an owner or the versions of the document a config is for. It can hold anything, and xml2arrow does not look at it |

A table:

| Key | | Meaning |
|---|---|---|
| `rows` | required | The path of the row element, or a list of paths |
| `columns` | required | Column name → column. `{}` is allowed: the table is then counted, for `position`, but left out of the result |
| `defaults` | optional | Column settings for this table |

- Tables and columns come out in the order they are written.
- An unknown key is an error, at every level except inside `metadata`.
- Writing a table or column name twice is an error.
- Names may hold any character but must not be empty.
- A file without `version`, or with `version: 1`, is a version 1 file. It loads
  as it does today.

## Rows

1. A row starts at the start tag of an element that `rows` matches, and is
   written at its end tag. Nothing else starts or ends a row.
2. Rows are in the order in which they end. If a table's rows lie inside each
   other, the inner row therefore comes first. Sort by `key` for document order.
3. `rows: /` gives one row for the whole document. It is also written
   if `stop_after` ends the parse, so a header can be read this way.
4. A list, `rows: [/trades/buy, /trades/sell]`, puts both kinds of element in one
   table. An element that several of the paths match is still one row.
5. Two tables may have the same `rows`.
6. A column belongs to the table that declares it. No other table can take its
   value.
7. If rows of one table lie inside each other, a value belongs to the innermost
   open row. The text of an outer row's element with `text: all` still includes the
   text of the rows inside that element.
8. A path that can only ever lead into another row of the same table, such as
   `folder/name` with `rows: /r/**/folder`, never finds anything. That is an error
   when the file loads.

`rows` paths start with `/`, and name an element, not an attribute.

## Paths

| Write | Meaning |
|---|---|
| `name`, `a/b` | Elements below the row |
| `.` | The row element itself |
| `@id`, `a/@id` | An attribute. Always the last step |
| `../@unit`, `../../h/date` | Outside the row, counted from the row element upwards |
| `/report/@date` | From the top of the document |
| `*` | Any one element |
| `**` | Any number of elements, also none |
| `p[@name='t']` | Only elements with exactly this attribute value |
| `[new, old]` | A list: any of these paths |
| `m:value` | An element in a namespace, see [Options](#options) |

```text
path      = "/" | ["/"] steps | "."
steps     = { "../" } ( attribute | element { "/" element } [ "/" attribute ] )
element   = ( name | "*" ) [ condition ] | "**"
condition = "[@" name "=" quoted "]"
attribute = "@" name
name      = [ prefix ":" ] xml-name
quoted    = "'" any text without ' "'"  |  '"' any text without " '"'
```

- `..` is only allowed at the start, and not after a leading `/`.
- `**` cannot be the last element step, unless an attribute follows it. `a/**`
  would mean every element below `a`; `a/**/@id` is fine.
- One condition per step, only with `=`. The start tag decides it,
  so nothing is buffered. The value may contain `/`.
- A condition compares with the attribute value as XML defines it, so with
  references replaced, but not trimmed. If an element has both `id` and `x:id`,
  `[@id='1']` looks at `id`. If it only has attributes with a prefix, it looks at the
  first one.
- Many `**` and `*` together, or conditions on dozens of different attributes, can
  combine in more ways than fit in memory. Above a limit, about 10,000 combinations,
  the file does not load.
- `//`, a slash at the end, `./a` and `a/../b` are errors. Each has exactly one
  other spelling, and the error gives it.
- A path from the top of the document that begins with one of the `rows` paths reads
  inside the rows of that kind only. With `rows: [/r/title, /r/date]`, the column
  `{path: /r/title, nullable: true}` is null in the rows made by `date`.
- Names are case-sensitive. An element can match several columns, and each gets
  the value.

**YAML quotes.** A value that starts with `@` or `*` needs quotes: `"@id"`,
`"*/v"`. So does a condition inside `{ }`: `{path: "p[@name='t']"}`. Forgetting
them gives a YAML error, never a wrong value.

### Values from outside the row

A column may read outside its row, as `unit: ../@unit` does. The row path and the
column path share their first steps. The last element they share, here
`<readings>`, is the *shared element*.

1. The value holds for every row inside the same shared element. It is forgotten
   when that element ends. So a unit never leaks into the next station, nor into
   rows that lie elsewhere.
2. It has to come before the rows that need it. If it comes after a row that
   already went without it, the parse fails with a "late value" error. It never
   gives null for a value that is there.
3. A second value in the same shared element is a repeat (see [From XML to value](#from-xml-to-value)), even if
   there were rows in between.

Not allowed, each an error when the file loads:

- `**` in the shared part. If elements lie inside elements of the same
  name, "the unit around this row" is a different one at each depth, and one
  remembered value isn't enough.
  For elements that contain themselves, use `parent` and join.
- The text of an element that contains the row, such as `..`. It is not
  complete until after the row. Its attributes are fine.
- A path that might lead back into the row, such as `../*` next to
  `rows: /d/r`. The two paths must part at steps that can't be the same element:
  different names, or different values for the same attribute. With several `rows`
  paths, it may not lead into any of those rows either.
  If `rows` has a `**` at that point, as in `/r/**/item`, an attribute such as
  `/r/head/@date` is fine as long as it can't be in an `item`. A text such as
  `/r/title` is not: `title` could contain an `item`.
- With several `rows` paths: a value that rows of one kind find, but that would also
  reach nearby rows of another kind, whose path leads elsewhere. With
  `rows: [/r/group/a, /r/b]`, `../@id` is the `group`'s for one and the `r`'s for the
  other. Use one table for each kind of row.
- A list column, or `on_repeat: last`. Earlier rows would have seen a
  different value than later ones.

## Where a column gets its value

A column is a path, or a block with exactly one of these keys:

| Key | Column type | Value |
|---|---|---|
| `path: name` | `type`, default `string` | The text of an element, or an attribute |
| `key: stations` | uint64 | The number of the `stations` row this row is, or lies in |
| `parent: folders` | uint64, nullable | The number of the nearest `folders` row *around* this one. Null if there is none |
| `position: stations` | uint32 | The same row, but counted from 0 within its parent element |
| `info: element` | string | The name of the row's element, without its prefix unless `names: literal`. Not for `rows: /` |
| `info: line` | uint64 | The line on which the row starts, from 1. A line ends with a line feed |
| `info: byte` | uint64 | The byte offset of the `<` of the row. A byte order mark counts as 3 bytes |
| `info: document` | uint32 | Which document of a session, from 0. Otherwise 0 |

`unit: ../@unit` is short for `unit: {path: ../@unit}`.

### `key` and `parent`

- Rows are numbered from 0 in the order of their start tags. Except for rows that
  lie inside each other, that is also the order of the rows in the table.
- In a session the numbers go on from document to document, so they stay unique.
  A failed document uses none. A separate parse starts at 0 again, so to load many
  files into one table, use a session or keep the file name beside the key.
- `key: t` in table `t` itself is its primary key. In another table it is the link
  to it. By giving both the same column name, the join is visible in the file.
- `key: t` must be certain to exist. This is checked when the file
  loads: each `rows` path must start with one of `t`'s `rows` paths, step by step.
  If a row only might lie in a `t` row, use `parent: t`.
- With `stop_after`, rows that are still open are not written. Rows written before
  that can therefore hold a key that has no row.

### `position`

For numbers like those of the `levels` columns in version 1. Not for joins: they start again
in every parent element.

- `in: /report` counts within that element instead. It must be a path
  that `t`'s `rows` start with. `in: /` counts through the whole document.
- `in` is required if `t`'s `rows` contain `**`, or have different parent
  elements, and may not contain `**` itself.
- `t` must be this table or one around it, as for `key`. A table with `rows: /` has
  one row, so its position is an error.
- More rows than a uint32 can count is an error.

## Column settings

These go with `path`:

| Setting | Values | Default |
|---|---|---|
| `type` | see below | `string` |
| `nullable` | `true`, `false` | `false` |
| `default` | a value of the column's type | none |
| `whitespace` | `trim`, `keep`, `collapse` | `trim` |
| `text` | `plain`, `own`, `all` | `plain` |
| `on_repeat` | `error`, `first`, `last` | `error` |
| `on_invalid` | `error`, `missing` | `error` |
| `null_values` | a list of texts | `[]` |
| `scale`, `offset` | numbers, for `float32` and `float64` only | 1 and 0 |

A setting that cannot have an effect is an error, such as `text` on an attribute,
`on_invalid` on a `string`, or `whitespace` on a number without `null_values`.

### Types

| Type | Accepts |
|---|---|
| `string` | Any text |
| `bool` | `true/false`, `1/0`, `yes/no`, `on/off`, `t/f`, `y/n`, in any case |
| `int8` … `int64`, `uint8` … `uint64` | As version 1. `1.5` and `30 units` are errors |
| `float32`, `float64` | As version 1, with `NaN` and `inf` |
| `date` | `2026-01-31` |
| `timestamp(ms)` | A moment: date, time and offset, such as `2026-01-31T08:00:00Z` or `…+02:00`. Stored in UTC |
| `datetime(ms)` | A date and time without an offset. Stored without a time zone |
| `list<T>` | Any number of values of one of the types above |

- The unit is `s`, `ms`, `us` or `ns`.
- Dates and times are written as in XML Schema: four digits for the year, a `T`
  between date and time, and seconds. `24:00:00` is midnight at the end of the day.
  A leap second, `23:59:60`, is an error, because Arrow cannot store it.
- In Arrow the time zone of a `timestamp` is `+00:00`, which is UTC.
- The time zone is never guessed. `timestamp` without an offset is an
  error, and so is `datetime` with one.
- Digits that don't fit the unit are an error, not cut off, unless they
  are zeros. `…00.1234567Z` needs `ns`.
- A list is empty if nothing matches. It therefore takes no `nullable`,
  `default` or `on_repeat`. In a list of numbers, an empty element is an error; in a
  list of strings it is `""`. The items are in the order of the document, and the
  attributes of an element come before its text. `max_value_bytes` is for each item. Lists
  have no `null_values` or `on_invalid`.

### From XML to value

In this order:

1. **Collect.** The text and CDATA of the element, with character references and the
   five standard entities replaced. Any other entity is an error. Comments are
   skipped.
2. **Markup.** What happens with elements inside the text, `a <b>bold</b> word`:
   - `plain`: an error. It also catches a path that stops one element too early.
   - `own`: only the element's own text, `a  word`.
   - `all`: including the text of the elements inside it, `a bold word`.
3. **Repeat.** A second matching element in the same row. `on_repeat` decides.
   As in version 1, an empty element followed by one with text is not a repeat.
   `first` and `last` skip empty elements if there is one with text.
   With `path: [price, price/@value]`, the attribute comes before the text.
   `first` is still an error if the value it would skip lasts longer than the first
   one, which is possible for values from outside the row: rows after the first one's
   element would miss it.
   Two attributes that match one path, such as `id` and `x:id`, are a
   repeat too.
   Matches for one column and row that lie *inside each other*, such as
   `<title>a<title>b</title></title>` with `**/title`, are always an error, also with
   `first` and `last`. Only an element and its own attributes may both match.
4. **Whitespace.** `trim` removes it at both ends, `keep` leaves it, `collapse`
   trims and makes one space of every run. Whitespace written as CDATA or as a
   character reference stays. The same rule holds for attributes. For other types than `string`, whitespace at the ends never matters.
5. **Missing or not.** A value is missing if
   - there is no such element or attribute,
   - the text is empty or blank and the type is not `string`, also if it is written
     as CDATA, or
   - the text is one of `null_values`.

   An empty element in a `string` column is `""`, not missing. To treat it as
   missing, add `""` to `null_values`.
6. **Convert** to the type. If that fails, it is an error, or with
   `on_invalid: missing` the value counts as missing.
7. **Scale** and offset: `value * scale + offset`.

A missing value becomes null with `nullable: true`, the `default` if there is one,
and is otherwise an error. This is the same for every type, strings included.

- `nullable` and `default` together are an error, because null could never occur.
- `on_invalid: missing` and `null_values` need `nullable: true` or a `default`.
- `default` is the final value. It isn't scaled, and it is checked when the file
  loads. `default: null` is an error: write `nullable: true`.

## Defaults

`defaults` sets `whitespace`, `text`, `on_repeat`, `on_invalid` and `null_values`
for a file or a table. The nearest one counts: column, then table, then file.

```yaml
version: 2-preview
defaults: {whitespace: keep, null_values: [N/A, "-"]}
tables:
  items:
    rows: /data/item
    defaults: {text: own}
    columns:
      note:  {path: note, nullable: true}
      code:  {path: "@code", null_values: []}
      count: {path: count, type: int32, default: 0}
```

- A default that doesn't apply to a column is skipped, where the same
  setting on the column itself would be an error. So `text: own` above does nothing
  for `code`, and `null_values` does nothing for a column that is neither nullable
  nor has a default.
- `type`, `nullable`, `default`, `scale` and `offset` can't be set here. They say
  what a single column is.

## Options

| Option | Values | Default | Version 1 |
|---|---|---|---|
| `namespaces` | prefix → URI | none | – |
| `names` | `local`, `literal` | `local` | `strip_namespaces` |
| `stop_after` | list of element paths | `[]` | `stop_at_paths` |
| `unmatched` | `ignore`, `error` | `ignore` | `error_on_unmatched_fields` |
| `truncated` | `error`, `accept` | `error` | `allow_truncated_input` |
| `max_value_bytes` | number | no limit | same |

**Namespaces.** A name without a prefix matches that name in any namespace. To be
exact, name the namespace once and use your own prefix:

```yaml
version: 2-preview
options:
  namespaces: {m: "http://example.com/measure"}
tables:
  readings:
    rows: /m:report/m:reading
    columns:
      value: {path: "m:value", type: float64}
      id:    "@id"
```

The URI counts, not the prefix in the document. A prefix that isn't listed is an
error when the file loads. `names: literal` compares names exactly as written in
the document, prefix included. It is the fastest way, and can't be combined with
`namespaces`.

An attribute without a prefix is in no namespace, as XML has it, also where `xmlns`
sets one for the elements. `m:id` therefore never finds a plain `id`.

**`stop_after`** ends the parse after the first end tag that matches. Rows still
open are dropped, except the row of `rows: /`.

**`unmatched: error`** fails if a `path` column got no value in the whole document,
or in a session in none of the documents. It lists every such column.

**`truncated: accept`** keeps the finished rows of a document that breaks off.

## In an editor

There is a [JSON Schema](../schema/config-v2-preview.json) for the format. With this
line at the top of a config, an editor completes keys, explains them, and marks
mistakes while you type:

```yaml
# yaml-language-server: $schema=https://raw.githubusercontent.com/mluttikh/xml2arrow/main/schema/config-v2-preview.json
version: 2-preview
tables:
  items:
    rows: /data/item
    columns: {id: "@id"}
```

This works in editors that use the YAML language server, such as VS Code with the
YAML extension by Red Hat. `migrate` writes the line for you.

The schema knows keys, types and words. Whether a path makes sense, and whether
settings go together, shows when the file loads, or with `check`. It asks for numbers
and booleans without quotes, although quoted ones load too.

## Tools

The module `xml2arrow::tools` helps to write a config. The tools read a document into
memory, so use a sample. All results can be printed.

**`describe`** shows what is in a document, as a start for a new config:

```rust
println!("{}", tools::describe(xml)?);
```

```text
report: 1
  station: 2, up to 2 in one report
    @id: 2, string such as "S1"
    name: 1, not in 1 of 2 station, string such as "North"
```

**`check`** tries a config on a document. It names every path that finds nothing,
which a parse does not tell you:

```rust
println!("{}", tools::check(yaml, xml)?);
```

```text
Table 'stations' has 0 row(s)
Path '/report/statoin' in 'rows' of table 'stations' finds nothing: there is no 'statoin' in '/report'; did you mean 'station'?
```

**`migrate`** converts a version 1 config, and **`diff`** compares the output of two
configs on a document:

```rust
let old = Config::from_yaml_file("old.yaml")?;
let migration = tools::migrate(&old)?;
std::fs::write("new.yaml", migration.yaml())?;
println!("{}", migration.notes().join("\n"));

let new = Parser::from_yaml_file("new.yaml")?;
println!("{}", tools::diff(&Parser::new(&old)?, &new, xml)?);
```

The new config gives the same tables, apart from what is in the notes.

## Coming from version 1

| Version 1 | Version 2 |
|---|---|
| A table's rows are the children of its `xml_path` | `rows` names the row elements themselves |
| `xml_path` from the top of the document | `path`, usually from the row |
| `levels`, with a `<level>` column for each | `key`, `parent` or `position`, where you want them |
| `data_type: Utf8` | `type: string`, or leave it out |
| A missing `Utf8` value is `""` | An error, unless there is `nullable` or a `default` |
| Whitespace around text stays, unless `trim_text` | `whitespace: trim` is the default, also for attributes |
| `parser_options` | `options`, with the names in the table above |
| `validate_attributes`, `validate_closing_tags` | Always on |

## Not possible

Full XPath, and anything that needs the whole document in memory. Dates are ISO 8601
only. A path has at most one condition per step, and only with `=`.
