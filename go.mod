module github.com/sixty-sh/sixty-go

// No dependencies, deliberately. This package is compiled into other people's
// production binaries; everything it needs — HTTP, base64, context, sync,
// database/sql/driver — is in the standard library, and a module that carries
// nothing cannot force a version choice on anybody.

// 1.22 for math/rand/v2, whose Uint64 is per-processor and lock-free. The
// aggregator picks a stripe per span with it, and a global RNG behind a mutex —
// which is what math/rand v1 has when unseeded on older toolchains — would
// reintroduce exactly the contention the striping exists to remove.
go 1.22
