# Security policy

Spotlite 1.x is a pre-release SDK for trusted local or backend workloads. It is
not a sandbox for arbitrary public uploads, URLs, plugins, or model checkpoints.
Report vulnerabilities privately to the repository owner; do not include keys,
tokens, signed URLs or licensed imagery in a public issue.
See [the redesign security review](docs/security-review.md) for findings,
dependency advisories, tests, and release gates.

## Operational defaults

- Use a distinct least-privilege Satellogic account/contract and environment
  secrets per deployment. Do not expose them in browser builds.
- Prefer rotating OAuth client credentials to static access tokens.
- Keep transport debug logging disabled. Do not serialize raw Item objects,
  private assets, order responses or session headers into an external API.
- Run raster workers with restricted filesystem, network and memory permissions.
- Use reviewed package locks in deployments and audit dependencies continuously.
- Explicitly approve external vision transmission and check imagery terms.
- Do not upload credentials, licensed imagery or model weights to GitHub.
