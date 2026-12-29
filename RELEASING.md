# Releasing p2p-localhost

`p2p-localhost` is distributed via:

1. **npm** (`npx p2p-localhost <port>` / `npm install -g p2p-localhost`).
2. **GitHub Releases** — packed `.tgz` tarball with SHA-256 checksum.

## One-Time Setup Before First Release

1. Add `NPM_TOKEN` (a 90-day npm Granular Access Token with `Read and write` on `All packages` and `Bypass 2FA` checked so a brand-new unscoped package can be created) to `cristicretu/p2p-localhost` GitHub Actions secrets:
   ```bash
   gh secret set NPM_TOKEN --repo cristicretu/p2p-localhost
   ```
2. Once `v0.1.0` exists on npm, you can switch `p2p-localhost` to npm Trusted Publishing (OIDC) — `.github/workflows/release.yml` already sets `permissions: id-token: write`.

## Publishing a New Version

1. Bump `version` in `package.json`, run local verification, and commit:
   ```bash
   npm test
   npm pack --dry-run
   git commit -am "release: v0.1.0"
   ```
2. Tag and push:
   ```bash
   git tag v0.1.0
   git push origin main --tags
   ```
3. `.github/workflows/release.yml` runs unit + Chromium E2E tests, attaches the tarball and `.sha256` to the GitHub Release, and publishes `p2p-localhost` to npm.
4. Note npm's async staging scanner: brand-new packages may briefly report `0.0.0-stage` from `npm view p2p-localhost version` for 1–2 minutes before flipping to `0.1.0`. Verify with:
   ```bash
   npx -y p2p-localhost@0.1.0 --version
   ```
