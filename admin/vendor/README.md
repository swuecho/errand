# Vendored JavaScript

Copied unchanged from the npm packages, so the page needs no CDN and no build
step. Each is built into the library (see `../dune`) and served under
`assets/`.

| File | From | Version | License |
| --- | --- | --- | --- |
| `preact.js` | `preact/dist/preact.module.js` | 10.29.8 | MIT, `LICENSE.preact` |
| `preact-hooks.js` | `preact/hooks/dist/hooks.module.js` | 10.29.8 | MIT, `LICENSE.preact` |
| `htm.js` | `htm/dist/htm.module.js` | 3.1.1 | Apache-2.0, `LICENSE.htm` |

To update, `npm pack preact@<version> htm@<version>`, unpack, and copy the
same files over these.
