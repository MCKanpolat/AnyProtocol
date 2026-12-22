# Contributing to AnyProtocol

Thanks for contributing to AnyProtocol. Please open an issue or discussion
before beginning substantial work so that the proposed change can be aligned
with the project direction.

## Development workflow

Tests run on every runtime the packages target, so install the .NET 8, .NET 10
and .NET 11 runtimes (the SDK version is pinned in `global.json`). A missing
runtime does not skip its tests: the test host for that framework fails to
start, so check that every project reports a `Passed!` line. With only the
.NET 11 runtime installed, `DOTNET_ROLL_FORWARD=Major dotnet test` runs the
other targets on .NET 11.

Broker tests use Docker through Testcontainers. Set
`ANYPROTOCOL_REQUIRE_BROKER_TESTS=true` to fail instead of skip when Docker is
unavailable.

- Keep pull requests focused on one change.
- Add or update tests for behavior changes and bug fixes.
- Run `dotnet test AnyProtocol.slnx` before opening a pull request.
- Do not include secrets, generated binaries, or unrelated formatting changes.

## Contributor licensing

AnyProtocol is licensed under the GNU Lesser General Public License, version 3
or any later version (LGPL-3.0-or-later).

By submitting a contribution, you confirm that you have the right to submit it
and grant the project and all recipients the right to use, modify, and
redistribute that contribution under LGPL-3.0-or-later. Contributions are
therefore accepted under the same LGPL-3.0-or-later terms as the rest of the
project ("inbound = outbound").

Do not submit code, assets, or documentation copied from sources whose license
is incompatible with LGPL-3.0-or-later. If your contribution is made on behalf
of an employer or other organization, ensure that you have the authority to
license it under these terms.

## Attribution and branding

Contributions must preserve applicable copyright and license notices. The
AnyProtocol name and logo are governed by the [trademark policy](TRADEMARKS.md)
and are not granted by the GPL license.
