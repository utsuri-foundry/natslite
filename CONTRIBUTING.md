# Contributing

natslite stays small and generic:

- standard library only, one package at the repository root;
- nothing about a particular deployment, subject naming or stream;
- new behaviour only when a caller needs it.

Tests use the fake server in `natslite_test.go` and synthetic values, never a
real server or credential. Comments only where the code cannot say it.

```sh
nix develop    # the pinned Go toolchain
make check     # gofmt check, go vet, go test, go build
make verify    # check + archcheck + race + modules
make security  # govulncheck (network lane)
```

`architecture.json` lists the imports the package may use; a new import
updates it in the same change.

## Versions

Releases are tags, `vX.Y.Z`. A change that can break a caller is a new major
version; new behaviour is a minor version; fixes are patches.
