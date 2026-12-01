# AGENTS.md

How to work in `natslite`. Read `README.md` first: it says what the client
does and, as much, what it does not.

## Rules

- Go, standard library only, one package at the repository root. A new
  import updates `architecture.json` in the same change; `make architecture`
  runs `go tool archcheck`, a development tool in `go.mod`, never linked
  into the library.
- It stays generic: nothing about a particular company, deployment, subject
  naming or stream. Callers keep those.
- It grows only when a caller needs more, as a minor version. A change that
  can break a caller is a new major version (README, Versions).
- Follows the engineering standards recorded in `.utsuri-standards.toml`,
  profile go. `make check` and `make verify` pass before a pull request; run
  them from `nix develop`, which pins the toolchain.
- Comments only where the code cannot say it; exported names carry short
  doc comments. No em or en dashes anywhere.
- Tests use the fake server in `natslite_test.go` and synthetic values; never
  a real server address or credential.
