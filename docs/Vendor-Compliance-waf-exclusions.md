# WAF exclusions: Vendor Compliance tracker

> Re-checked against the code on 2026-12-08. First generated on 2026-10-30.
> **Update this file in the same PR as any change to a route, method, query parameter, custom
> header, cookie, content type, upload, body shape or non-browser caller** (see
> `.claude/skills/waf-compatibility/SKILL.md`). The company-wide write-up covering all five apps,
> with the consolidated rule list IT applies, is
> https://claude.ai/artifact/Q6EaFGC4UZ5CtvxjKJdzMA.

## How to read this

- **Part A** rows are deterministic: they follow from the code and are applied before cutover.
- **Part B** rows are candidates: the rule fires on the *value* a person types later, which code
  cannot predict. They are confirmed from the WAF log while the policy runs in Detection mode,
  then promoted.
- Exclusion rows are `match variable | operator | selector | scope | why`, which is the shape
  Application Gateway takes (Azure CLI `az network application-gateway waf-policy managed-rule
  exclusion add`, or the portal's Managed rules > Exclusions blade).

## Settings common to every Buffalo app (applied on the gateway, not in this repo)

| Setting | Value | Why |
| --- | --- | --- |
| Host header to backend | the custom domain, never rewritten to `*.azurestaticapps.net` | SWA picks the site and builds the Entra redirect from it |
| Health probe | `/`, accept 200-399 | `/` answers 302 to sign-in when there is no cookie. `/api/health` is not a usable probe either: without a cookie it answers 302 or 401, never 200 |
| Backend request timeout | 120 s (default 20 s) | long requests; SWA itself kills a Function at 45 s |
| Rule set | Microsoft Default Rule Set 2.2 (this file was first written against DRS 2.1), anomaly threshold 5, per-rule exclusions | |
| Request body inspection | on, first 128 KB | |
| Max request body size enforcement | **off** | raw-body uploads up to 30 MB across the apps; a raw body is not a "file upload" to the WAF |
| `RequestCookieNames` StartsWith `StaticWebAppsAuth` | global | SWA session cookies are opaque base64 |
| `RequestArgNames` Equals (one entry per name) `id_token, code, state, session_state, post_login_redirect_uri, post_logout_redirect_uri` | global | the `/.auth/login/aad/callback` form post, the sign-in redirect, and the Sign out link (`/.auth/logout?post_logout_redirect_uri=/`, in the dashboard since 2026-11-02) |

## This app

No custom domain is registered in the repo. The name `blue-hill-02eed4f0f` appears only in a
workflow file name and its deploy-token secret name; the actual hostname is not written anywhere
in the repo. Two deploy workflows exist with different tokens
(`azure-static-web-apps-blue-hill-02eed4f0f.yml` and `azure-static-web-apps.yml`, both on push to
`main`), and the second token could point at a different resource. Confirm in the portal that
there is one live hostname, read it from the Static Web App's Overview page, and point the gateway
at that one.

### Sign-in requirement and headers now apply (Dec 2026)

`staticwebapp.config.json` used to sit at the repo root, while both workflows deploy
`app_location: dashboard`. SWA reads the file from the deployed folder, so it was ignored: no
sign-in requirement on `/*` or `/api/*`, no 401 redirect, no CSP. It now lives at
`dashboard/staticwebapp.config.json` (Dec 2026 fix, not yet deployed at the time of writing).
After that deploy:

- Every route, `/api/*` included, needs a signed-in SWA session (`allowedRoles: ["authenticated"]`);
  a request with no cookie gets a 302 to `/.auth/login/aad`. Requests that reach the API through
  the gateway therefore always carry the `StaticWebAppsAuth*` cookie.
- `/.auth/login/github` and `/.auth/login/twitter` answer 404.
- Every response carries `Content-Security-Policy`, `X-Content-Type-Options: nosniff` and
  `Referrer-Policy`. These are response headers; the gateway passes them through.

The code's own checks are unchanged: writes call `requireAdmin` (401 without a principal, 403 if
not an admin), and a guest principal is refused with 403 `{error:'guest'}` on every route by the
`preInvocation` hook in `api/src/guestGate.ts`.

### Request surface

| Item | Detail |
| --- | --- |
| Front end | `dashboard/index.html` only; Google Fonts direct from the browser |
| Routes | 15 registered handlers, 18 route and method pairs under `/api/*`: 11 GET, 4 POST, 3 DELETE (table below) |
| Methods the browser uses | GET, POST, DELETE (`/api/admin-users/{email}`) |
| Content types | `application/json` only; DELETE has no body |
| Custom request headers | none sent by the dashboard. The API reads only `x-ms-client-principal`, which SWA injects after sign-in |
| Cookies | SWA auth cookie only; the app sets none |
| Query parameters | `scope`, `fresh`, `months`, `q` (typed person name, 2+ chars) |
| Path parameters | `{id}` numeric; `{email}` percent-encoded; `{vendor}` a normalised vendor name on two DELETE routes the dashboard does not call. All three DELETE handlers run `decodeURIComponent` on the route parameter, so a value that still holds a literal `%` after the platform's own decoding answers 500 |
| Largest body | under 2 KB (no cap in code; see Gateway settings) |
| Machine callers | none |
| Response caching | API reads answer `Cache-Control: private, max-age=..., stale-while-revalidate=3600` (was `public` until 2026-12-08), so only the person's own browser may keep them. `fresh=1` reads and all error responses answer `no-store`. Do not turn on response caching for `/api/*` at the gateway |
| Error bodies | a short fixed sentence (500 or 503). Raw SQL and driver text goes to the Function log only since 2026-12-08 |

### Routes

Every route is `authLevel: 'anonymous'` at the Functions layer and, after the config fix, needs a
signed-in session at the SWA layer. Caller is the dashboard in the browser unless noted.

| Path | Methods | Check in code | Caller |
| --- | --- | --- | --- |
| `/api/health` | GET | none | not called by the dashboard |
| `/api/me` | GET | 401 without a principal | browser |
| `/api/sync-status` | GET | none | browser, every page load |
| `/api/tracker` | GET | none | browser |
| `/api/projects/{id}` | GET | `{id}` must be numeric | browser |
| `/api/unmatched-meetings` | GET | none | browser |
| `/api/metrics` | GET | none | browser |
| `/api/settings` | GET, POST | POST: `requireAdmin`. Six body keys, all enums: `vendorSource` (`either`, `directory`, `commitment`), `requireVendorPresent`, `allowTitleMatch`, `allowNameVariantMatch`, `requireMeetingHeld` (each `0` or `1`), `adminMode` (`open`, `allowlist`). Any other key or value is ignored | browser |
| `/api/overrides` | GET, POST | POST: `requireAdmin` | POST from the browser; GET not called by the dashboard |
| `/api/overrides/{projectId}/{vendor}` | DELETE | `requireAdmin` | not called by the dashboard (it clears with POST `status: 'clear'`) |
| `/api/manual-vendors` | POST | `requireAdmin` | browser |
| `/api/manual-vendors/{projectId}/{vendor}` | DELETE | `requireAdmin` | not called by the dashboard |
| `/api/admin-users` | GET, POST | POST: `requireAdmin`, `email` must contain `@` | browser (Settings) |
| `/api/admin-users/{email}` | DELETE | `requireAdmin`; 409 for a bootstrap admin or the last admin | browser |
| `/api/people` | GET | none | browser (typeahead) |

### Part A

Nothing beyond the common settings.

### Part B

| JSON key or location | Endpoint | Content | Rules to expect |
| --- | --- | --- | --- |
| `note` | `POST /api/overrides` | a typed note, and an app-built sentence with parentheses, e.g. `Confirmed from the Review Queue: ... under a shorter name (2026-10-01).` | 942xxx |
| `vendor_normalized`, `vendor_name` | `POST /api/overrides` | a company name (the dashboard sends the normalised form; `vendor_name` is for scripts) | 942xxx |
| `meeting_date` | `POST /api/overrides` | a date string the handler reads but the dashboard does not send; not format-checked in the handler | none expected |
| `vendor_name`, `trade`, `note` | `POST /api/manual-vendors` | company names with `&`, commas, periods, apostrophes (`trade` and `note` are not sent by the dashboard) | 942xxx |
| `email` | `POST /api/admin-users` | an email address or UPN | none expected |
| `q` query | `GET /api/people` | a typed name fragment | 942xxx on apostrophes |
| `{vendor}` path segment | the two DELETE routes | a name in the URL path | 920xxx, 942xxx |
| `{email}` path segment, DELETE method | `/api/admin-users/{email}` | a percent-encoded email | 911100 if it fires |

No field carries HTML, markdown, URLs, base64, file names or SQL text. Free text reaches SQL only
as bound parameters.

## Gateway settings this app needs

| Setting | What the code does | Recommendation |
| --- | --- | --- |
| Backend request timeout | The longest routes are the SQL reads: `/api/tracker`, `/api/projects/{id}`, `/api/metrics`, `/api/unmatched-meetings`, `/api/sync-status`. The mssql client allows 60 s per query (`requestTimeout: 60_000`, `connectionTimeout: 30_000` in `api/src/db/client.ts`) and retries once on a dropped connection; on a cold instance the guest gate can add up to 10 s (Entra token and Graph, 5 s each). Under Fabric throttling a read can run past 30 s. SWA ends a managed Function response at about 45 s, so 45 s is the real ceiling. | At least 60 s; the common 120 s is fine. All five routes above need it. |
| Request body size | Largest body is a POST to `/api/overrides` or `/api/manual-vendors`, a few hundred bytes. No cap in code; the SQL columns cap the stored values (`note` `NVARCHAR(1000)`, `vendor_normalized`, `vendor_name` and `trade` `NVARCHAR(256)`, `email` `NVARCHAR(256)`), so a longer value fails the write. | Nothing near the 2 MB inspection limit. No per-URI policy needed. No file uploads. |
| Methods and content types | GET, POST, DELETE. `application/json` on POST, no body on GET and DELETE. | DELETE on `/api/admin-users/{email}`: watch 911100. |
| Non-browser callers | None. Both workflows only build and deploy. | |
| Host and Origin | The code reads none of `Host`, `X-Forwarded-Host`, `Origin` or `Sec-Fetch-Site`, and has no allowed-origins setting. All browser URLs are relative. SWA builds the Entra redirect from the host the request arrived on. | Pass `Host` through unchanged (the custom domain, or the one live `azurestaticapps.net` host if there is no custom domain). That host must be a redirect URI on the Entra app registration behind `AAD_CLIENT_ID`. |
