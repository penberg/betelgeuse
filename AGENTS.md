This is Betelgeuse, asynchronous I/O for Rust without `async`: a single
thread calls `step()` on the server and on the I/O loop, and nothing
advances unless its owner asks. A workspace of three members: `core/` is
the `betelgeuse` crate, `http/` is `betelgeuse-http`, and `examples/`
holds the example servers and clients. `README.md` says why, and
`TUTORIAL.md` describes the programming model.

## Coding Style

- **Never `pub(crate)`.** A definition is `pub` or not.
- One `use` per crate with nested paths, grouped `std`, external crates,
  `crate`, separated by blank lines.
- Doc comments say what a thing is or does, in plain sentences.
- A file reads top to bottom: a function comes before the ones it calls,
  helpers and foreign declarations last.
- Code that differs by system goes in `core/io/`, a file for each system
  (`linux.rs`, `darwin.rs`), not behind a `cfg` where it is used.

## Commits and Pull Requests

- A subject is `area: What changes`, as in `io/darwin: Clean up
  execute_completion() function`: the area is the directory or module
  (`io/linux`, `slab`, `http`, `examples`, `ci`), the rest imperative,
  all within 72 characters.
- It names the things that change, not the intent: `examples: Move echo,
  memcached and fetch into a workspace member`, not `Make the examples
  easier to find`.
- The body says why, and what was and was not verified.
- A pull request's title is a subject too, written the same way.

A pull request's description is mandatory and is written for a reader
who has not seen the code or the commits, and does not know how the
part being changed works. It stands on its own, in four parts:

1. **Background**: how the part being changed works today, as far as
   the problem needs it. A few sentences.
2. **Problem**: what is wrong or missing, and why it matters, with the
   case that showed it.
3. **Solution**: what the change does about it, as a whole. When most
   of the files changed are plumbing, say which have the logic.
4. **Results**: numbers for the claims, such as a benchmark, timings,
   or sizes, measured before and after where there is a before. Then
   what was verified and what was not. Say so when a claim cannot be
   measured.

Write it as it would be explained aloud: short sentences, plain words,
a number or an example for a claim, a table for before and after.

Leave the details of each change to the commits. A description does not
list the commits, retell their messages, or list every flag and fix. When
a pull request changes, rewrite its description to match.
