# Buffalo Construction — Prep-Phase Meeting Tracker (Vendor-Compliance)

> **Continuing this in a new session? Read "Resume Here" first, then `docs/setup.md`.**

## What this is

A tracker for the **Preparatory Meeting** BCI holds with each vendor before that vendor starts
work on a job. For every active project it lists every vendor and answers one question per row:
**has their prep meeting happened — yes or no.**

The meetings are created in Procore from the meeting template at
`.../tools/meetings/create/383995`, retitled with the vendor's name
("Preparatory Meeting - ZIP"), and the vendor is normally added to the meeting's attendee list.
Those two facts — the title and the attendee list — are the two signals the tracker matches on.


## Azure Application Gateway WAF (Oct 2026)

IT fronts this app with an Application Gateway WAF (OWASP DRS 2.1), tuned from an inventory
of what the app sends: `docs/Vendor-Compliance-waf-exclusions.md`. **A change to a route, method, query parameter,
custom header, cookie, content type, upload, request body shape or a non-browser caller is a WAF
change.** Read `.claude/skills/waf-compatibility/SKILL.md` before making one, update the
inventory in the same PR, and put a `WAF impact:` line in the PR description. A request the WAF
rejects is a 403 from the gateway with no Function log: the app never sees it. The write-up
covering all five apps is https://claude.ai/artifact/Q6EaFGC4UZ5CtvxjKJdzMA.


## 🛑 `staticwebapp.config.json` lives in `dashboard/` (Dec 2026)

It sat at the repo root while the workflow deploys `app_location: "dashboard"`, and SWA only reads the
config from the deployed folder. So the Entra sign-in requirement on `/*` and `/api/*`, the 401 redirect
to `/.auth/login/aad`, the CSP and the security headers were very likely never applied: the dashboard and
every read endpoint answered without sign-in (writes still needed a signed-in admin in code). Punch List had the
same bug until Sept 2026. Moved Dec 8 2026. Two consequences:

- **The CSP is enforced for the first time.** It allows only `'self'` scripts plus inline (the page loads nothing external
  but Google Fonts, which the CSP allows). A new external script, font or image host needs a CSP
  entry or it is blocked.
- **Sign-in needs `AAD_CLIENT_ID` + `AAD_CLIENT_SECRET`** in the SWA's Production environment variables.
  Without them the gate is a locked door, not an open one.

Check after the deploy: a signed-out `curl -i https://<host>/api/tracker` must answer 302 (to
`/.auth/login/aad`) or 401, never 200.

## Second pass of the WAF review (Dec 8 2026)

- **API responses are `Cache-Control: private`** (`meta()` in `_shared.ts`; they were `public`). The data is
  behind sign-in, and a shared cache such as the Application Gateway must not keep one person's answer for
  the next. Browser caching is unchanged.
- **Error bodies no longer carry raw SQL text** (`errorResponse`). The setup hint stays, the detail goes to
  the Function log, so read the log when debugging.

---

## ⚡ Resume Here — Current State (2026-08-12)

**Built end-to-end this session, from an empty repo.** The **ingest is now confirmed against live
Procore data** (20-project sample) — see *Answered by the first live runs* below. The gold, mirror
and dashboard layers are still stub-verified only.

```
Procore ─▶ fabric/ingest_vendor_compliance.py ─▶ silver_vendor_*
        ─▶ fabric/build_vendor_gold.py        ─▶ gold_vendor_*
        ─▶ pipeline mirror-vendor-to-sql (4)  ─▶ Safety-Dash SQL  dbo.vendor_*
        ─▶ api/ (SWA managed Functions)       ─▶ dashboard/index.html
```

### It lives in its own Fabric notebook

`Vendor Compliance - Prep Meetings`, two cells (ingest, then gold) plus `fabric/stop_session.py`
as a third, LAST cell (Nov 2026): it stops the Spark session when the work is done, because an
interactive session otherwise idles for the workspace timeout (20 min default) billing every node.
Run it on a **Small, single-node, no-autoscale** custom pool: both cells are HTTP loops against
Procore with sleeps and 429 waits, and a Medium autoscaling cluster bills every node while one
thread waits. Schedule it in a different hour from the Procore nightly notebook, or the two share
the 3,600/hr Procore budget and one sleeps through 429s on a billed cluster.
**Fully standalone** — it mints
its own Procore token from Key Vault and fetches its own project list, so it has no ordering
dependency on `main_ingestion.py` or the Procore Nightly/Friday notebooks. A failure here can't
take down the safety dashboard's run, and vice versa.

Its only external dependency is `dbo.projects` in the Safety-Dash SQL DB (for the active-project
filter and project names), which the existing Procore→safety mirror chain already maintains.

### Two decisions the user made, and why they shape everything

1. **Vendor roster = both sources, with a toggle.** Both Procore commitments
   (`work_order_contracts` + `purchase_order_contracts`) *and* the project directory
   (`/projects/{id}/vendors`) are ingested. Which one forms the checklist's denominator is the
   live `vendorSource` setting, defaulting to **`either`** (the union).
   **Commitments DO exist** — see *The commitments bug* below; an earlier claim that BCI didn't
   use them was a bug being misread as a fact. The default stays `either` deliberately: it is the
   only value that cannot silently *hide* a vendor, whichever roster a given project keeps current.

2. **This app shares the Safety-Dash Fabric SQL DB.** It does not get its own. Fabric's
   `Sql Usage` meter looks allocation-based (an idle database still bills a flat share of the
   capacity) and the F4 already breaches its interactive-delay threshold ~6× per 13 days — a
   fourth always-on SQL DB would cost real headroom for a tracker read a few times a day. The
   second reason matters more: **`dbo.projects` already lives there**, so "the same active
   projects as the other dashboards" is enforced by using the same rows through the same
   predicate, not by a duplicated definition that drifts.

### The matching engine (`build_vendor_gold.py`) — the heart of this

Two independent signals, emitted as **separate candidate rows** in `gold_vendor_prep_matches` so
the API can weight them live rather than gold collapsing them:

| Method | Rule | Confidence |
|---|---|---|
| `attendee` | The meeting has an attendee whose company **normalizes** to this vendor. Carries `attendee_attended` so the dashboard can insist on *Present* rather than *For Distribution Only*. | Strong — a direct record |
| `title` | The vendor's name appears as a **whole-token run** in the meeting title. | Weaker — text matching. Shown with a "Title match" chip, and can be switched off entirely. |

A vendor/meeting pair can produce **both** rows. That's intended — two independent confirmations
is exactly what you want.

**Why token-run and not substring.** `token_pad()` wraps a normalized string in spaces so
`INSTR` becomes a whole-token test: `" zip "` is found in `" preparatory meeting zip "` but
**not** inside `" preparatory meeting zipper "`. Without that padding a three-letter vendor
abbreviation matches the middle of unrelated words. Verified against the real titles: the
match matrix is a clean diagonal — ZIP/MAKK/Excel/KCC/Precision/Verastegui/East&Westbrook each
hit only their own meeting, and `Excel` does not match `Excelsior Roofing`.

**`title_matchable()` is load-bearing.** A vendor whose entire normalized name is meeting
boilerplate (a company literally named "Meeting", or one under 3 characters) is refused for title
matching — otherwise it matches *every* prep meeting. Verified: without the guard, a vendor named
"Meeting" matches all three sample titles.

### ⚠️ `normalize_company` exists in THREE places and they must stay byte-identical

`fabric/ingest_vendor_compliance.py`, `fabric/build_vendor_gold.py`, and `api/src/normalize.ts`.
The two Python copies **write** the keys stored in `vendor_roster` / `vendor_prep_matches`; the
TypeScript copy normalizes names a **human types** into the tracker (a manual vendor, an override
addressed by name). A silent divergence shows up as *every vendor reading "not held"*, or a
hand-entered vendor appearing as a second, permanently-outstanding company.

The rules are deliberately small so keeping them in sync is cheap:

- lowercase; `&` → `and`; **periods deleted** (not spaced); other punctuation → space; collapse
- strip trailing legal-entity tokens (`llc inc co corp ltd lp llp pllc pc pa …`)
- rescue an already-spaced acronym (`Smith L L C` → `smith`)

**Periods are deleted rather than turned into spaces, and that is a bug fix, not a style choice.**
Spacing them gives `L.L.C.` → `l l c`, three tokens that survive the suffix strip — so
`Smith & Sons, L.L.C.` and `Smith and Sons LLC` became two different vendors. Deleting is still
safe for `St. Louis Construction` because the following space survives.

Verified three-way identical across 26 real-world name shapes.

### Settings — all applied LIVE, never baked into gold

This is why there is deliberately **no `gold_vendor_prep_status` table**. Whether a match counts
depends on four things the safety team can change from a checkbox, plus per-vendor overrides.
Baking the answer into gold would mean a notebook + pipeline run every time someone flips one.
Gold emits candidate matches; the API resolves them.

| Setting | Default | Reasoning behind the default |
|---|---|---|
| `vendorSource` | `either` | Only value that can't hide a vendor. Both rosters are real in this tenant (the directory on ~every project, commitments on the jobs that have subcontracts written), and `either` is the union of them. |
| `allowTitleMatch` | **on** | This is how BCI names these meetings. Off drops most historical matches. |
| `requireVendorPresent` | **off** | The Present / Absent / For Distribution Only radio is frequently left at its default in the field. Switching this on before checking the data makes real meetings read as missed. Applies to attendee matches only — a title match has no attendance to inspect. |
| `requireMeetingHeld` | **off** | Procore's `held` flag is rarely flipped; requiring it makes nearly everything read "not held". |

### Admin access — `allowlist`, two people

`adminMode` defaults to **`allowlist`**. Admins are `cory.zilisch@` and
`justin.houston@buffaloconstruction.com` (`BOOTSTRAP_ADMINS` in `_shared.ts`);
everyone else who signs in is **read-only**. More can be added in Settings.

Sign-in is plain OIDC through SWA — the app registration needs only
**`User.Read`** (delegated) plus a redirect URI, ID tokens, and a client secret.
**Add the `email` optional claim**: the allowlist matches the principal's
address, and a token with no readable email/UPN claim matches nothing.

Three properties worth not breaking:

- **Bootstrap seeds are RECONCILED, not just inserted.** Rows in
  `dbo.vendor_admins` with `added_by = 'bootstrap'` are code-owned: dropping a
  name from `BOOTSTRAP_ADMINS` actually deletes their row on next start, rather
  than leaving a stale seed nobody remembers granting. Rows added through the UI
  carry the granting admin's address and are left alone.
- **`BOOTSTRAP_ADMINS` can't be removed through the API**, and the API refuses
  to remove the last admin. Both return 409 with the reason.
- **`ADMIN_MODE` env var is the break-glass.** Set it to `open` in the SWA
  Configuration blade to override the stored setting with no deploy. It exists
  for exactly one failure: an Entra token arriving with no email claim, where
  the allowlist has nothing to match and the fix would otherwise be a code
  change. `/api/me` reports `emails_seen` so that is diagnosable in one click.

Two deliberate details:

- **In `open` mode, having a principal is enough** — the check does NOT also
  require a readable email claim. Depending on how the Entra app is configured
  `userDetails` and the email claims can come back empty, and gating on an email
  would silently make everyone read-only, which is the exact opposite of what
  `open` is for.
- **`BOOTSTRAP_ADMINS` (in `_shared.ts`) can never be removed through the API**,
  and the API refuses to remove the last remaining admin. An editable admin list
  is an emptiable one, and the only other recovery route here would be a SQL
  console. Both refusals return 409 with the reason, so the UI can say which
  rule was hit rather than failing silently.

**Guest accounts are refused on every route (Nov 2026).** `api/src/guestGate.ts`,
registered as a `preInvocation` hook at the top of `api/src/index.ts`, so no handler can
forget it. A principal is a guest when a name claim carries `#EXT#`, an `idp` claim names
another tenant, `acct` is `1`, **or Microsoft Graph says the account's `userType` is `Guest`**
(app-only token on `AZURE_CLIENT_ID`, the Fabric service principal; needs `User.Read.All` on
that registration, otherwise the lookup fails, is logged as `guest gate: Graph lookup failed`,
and the claims decide). Cached an hour per oid. The answer is `403 { error: 'guest' }`; the
dashboard wraps `window.fetch` once (top of the script) and turns the first one into a
full-page notice with Sign out. One warning per refusal in the Function log with the claim
TYPES, never values. Why in code and not only Entra: "Assignment required" is checked at
sign-in only, and an SWA session cookie outlives it (IT's guest session on The Range survived
the setting). Set the Entra side too (Enterprise applications → this app → Properties →
Assignment required → Users and groups: an employee group). `cd api && npm test` (new
script; `pretest` runs `tsc`) covers it.

### The Metrics tab, and the two numbers it refuses to show

`GET /api/metrics?months=` → adoption snapshot, monthly series, project
leaderboard, most-seen vendors. Charts mirror the Safety Dashboard's
`drawChart`: inline SVG, dashed gridlines, 2px polylines, hover targets, legend.

**No "coverage over time" chart exists, deliberately.** The vendor roster is a
current snapshot mirrored from Procore — there is no record of who was on a
job's roster last March — so a past-month percentage would be measured against a
denominator we do not have. The monthly charts count only things that actually
happened: meetings held, projects participating, vendors credited, how each
meeting was recorded, whether attendance was ticked.

**Coverage % is shown but labelled as what it is.** Its denominator is every
company in the project directory, which includes owners, architects, inspectors
and suppliers. Until those are marked *Not applicable* it reads ~2% and badly
understates reality — so the tile says "coverage of all directory companies" and
a note points at **project adoption** as the trustworthy headline instead.

**Series colours: orange `#FF5F00` then steel `#2A6496`, fixed order, max two
per chart.** That is not aesthetic preference — it is the only pair inside
Buffalo's palette that survives an all-pairs colour-vision check. The obvious
three-way good/ok/bad painting fails outright: orange↔amber is **ΔE 4.6 under
deuteranopia**, so a red-green colourblind reader could not separate "attendee
list" from "unmatched" — the exact comparison the chart exists to make. That is
why "meetings that matched no vendor" is its own chart rather than a third line.
Re-run `scripts/validate_palette.js` before adding any series.

### Procore deep links

| Target | URL |
|---|---|
| Project | `https://app.procore.com/{project_id}/project/home` |
| Meeting | `https://app.procore.com/webclients/host/companies/18895/projects/{project_id}/tools/meetings/`**`details/`**`{meeting_id}` |

⚠️ **The meeting URL needs the `details/` segment.** Deriving it from the create
URL the team uses (`.../tools/meetings/create/383995`) by swapping the id in
gives `.../tools/meetings/{id}`, which 404s — that was the first attempt.
Verified against a real Procore URL. Same shape as the Safety Dashboard's forms
link. Both URLs are built by one function each in `dashboard/index.html`.

### Agenda vs Minutes — why most Review Queue rows exist

**A Procore meeting starts as an AGENDA and attendance cannot be recorded until
it is converted to MINUTES.** That single fact reframes the Review Queue: a prep
meeting with no vendor-side attendee is usually waiting on the super to convert
it, *not* evidence the meeting ran without the vendor. Only a meeting already
converted to minutes and still missing attendance is a missed step.

Treating the two the same reported a workflow state as a compliance failure —
the same shape of error as reading a discarded-row count as "BCI has no
commitments". The queue now splits them, leads with the actionable group, and
says plainly that converting a meeting is what lets the tracker credit the
vendor automatically.

⚠️ **`requireVendorPresent` can never be satisfied by an agenda-state meeting.**
Switching it on before the Agenda bucket is empty marks every un-converted prep
meeting as missed. The setting's help text says so.

It also explains two earlier measurements that looked like sloppiness and
weren't: the 101 attendees carrying **no status field at all** are agenda-state
meetings where nobody could tick a box yet, and title matching doing most of the
work is the correct behaviour for un-converted meetings rather than a weak
fallback.

**The field carrying this is being DISCOVERED, not assumed.** `meeting_state()`
probes `MEETING_STATE_FIELDS` plus minutes-marker keys, and the **MEETING STATE**
diagnostic prints every raw value it saw on every candidate key. If most
meetings come back `unknown`, that block says where to look instead. Cached
detail rows predate the field, so `ATTENDEE_RESOLUTION_VERSION` was bumped to
**4** — every prep meeting is re-read once, which is exactly what that guard is
for.

### The Review Queue is a worklist, not a list of failures

It holds prep meetings that need **something done to them**, and there are two
different somethings:

| Needs | Why it's there | Who fixes it |
|---|---|---|
| **A vendor** | Credited to no vendor at all — the sub is on neither Procore roster, or the title names nobody recognised. | Add the vendor in Procore, or add a manual vendor / override in the tracker |
| **Converting** | Still an **agenda**. Attendance is not recordable until it's converted to minutes, so this meeting can never be credited by the attendee signal however long it sits. | Convert it in Procore; the tracker then credits the vendor on its own |

⚠️ **An agenda-state meeting belongs in the queue even when it already
title-matched a vendor.** The first version restricted the queue to *unmatched*
meetings, which hid precisely the meetings that need converting: once title and
name-variant matching started crediting them, they dropped off the list while
still missing their attendance record. **The queue went from 26 rows to 1 — not
because the work was done, but because the work became invisible.** A queue that
empties as matching improves is measuring the matcher, not the process.

The un-converted meetings are surfaced in three more places so they can't be
missed: a **"Not converted to minutes"** chip wherever a meeting renders
(`minutesChip()` — one definition, so the wording can't drift), the same chip on
a vendor row whose credit came from an un-converted meeting (a weaker claim than
recorded attendance, and it says so), and an **Awaiting minutes** KPI + filter
chip on the projects page. The KPI is summed from the loaded rows so it always
matches the scope on screen, and is hidden entirely until the mirror carries
`meeting_state` — a "0" there would read as "nothing to convert", which is a
claim we can't make yet.

### The Review Queue is not decoration

Prep meetings that were logged but **can't be credited to any vendor** get their own tab rather
than being silently dropped. In the sample data that's the meetings titled with a person's name
("FDG Prep phase meeting - Blake Daher") and any sub missing from both Procore rosters. Every row
is either a vendor to add or a title to fix. Quietly discarding them would make the tracker's
percentages look better than the truth.

### Admin escape hatches (auto-created tables, NOT mirrored)

`dbo.vendor_settings`, `dbo.vendor_prep_overrides`, `dbo.vendor_manual_roster`. Kept out of the
mirror pipeline on purpose — a Copy activity's pre-copy `DELETE` would wipe every override nightly.

- **Override** a vendor to `held` / `not_held` / `not_applicable` with a note and author. `held`
  covers "the meeting happened, nobody logged it"; `not_held` dismisses a bad title match;
  `not_applicable` removes the owner/architect/inspector from the *denominator* rather than
  counting them as outstanding forever.
- **Manual vendor** adds a sub that neither Procore roster knows about. Without it the tracker can
  only ever be as complete as Procore's contract/directory hygiene.

### What was verified, and how

- `api/` `tsc --noEmit` clean; both fabric cells pass `py_compile`; all JSON + the workflow YAML
  parse.
- **`node scripts/smoke_dashboard.js` — the dashboard is LOADED, not just parsed.** Serves
  `dashboard/` against a stub API, drives all four tabs and the project drilldown in headless
  Chromium, and fails on any uncaught error, same-origin console error or 4xx. External origins
  (Google Fonts) are ignored on purpose — failing on a blocked CDN would train people to ignore
  the test. Run it before every push that touches `dashboard/index.html`.

  ⚠️ **`node --check` was the only gate, and it shipped a dead dashboard.** Markdown `**` around
  a URL path inside a block comment put a comment terminator *inside* the comment: it ended
  early, left a bare `details` as a live statement, and the page threw
  `ReferenceError: details is not defined` before a single handler bound — nothing rendered,
  nothing clickable. A bare identifier is valid syntax, so the parser was happy and review saw
  a normal-looking comment. **A syntax check cannot catch a runtime error; only running it can.**
  The smoke test was verified by re-introducing both shipped bugs and confirming each fails it.
- **256 emitted SQL statements** captured with the db stubbed, across **all 24 setting
  permutations** (3 vendor sources × 8 flag combinations) plus every write path — checked for
  balanced parentheses, bind parameters used but not bound, and references to CTEs that don't
  exist. Zero problems.
- **Normalization parity** proven three-way (both Python copies == TypeScript) across 26 names.
- **Title matching** proven against the nine real meeting titles from the Procore screenshots —
  clean diagonal, plus explicit negative controls (`Excel` ∌ `Excelsior`, `ZIP` ∌ `Zipper`,
  `Clark Construction` ∌ "Clark FDG assignment").

### ✅ Answered by the first live runs (2026-08, 20-project sample)

Four of the five unknowns are now settled against real data:

| Question | Answer |
|---|---|
| **Is the meeting template id exposed?** | **Yes — and it does NOT mean "preparatory meeting".** `383995` appeared on 63 meetings while the title rule accepted 30. That gap was first read as "the template is strictly better than the title heuristic", and the default became their union. Wrong: the team creates **pre-contract, kick-off and coordination** meetings from the same template and retitles them, so the union swept all of those into the tracker. The safety team's rule is literal — only preparatory meetings — and the TITLE is the only thing in the data carrying that distinction. `PREP_MATCH_MODE = "title"`, plus `PREP_TITLE_EXCLUDE`; the template id is now diagnostic only. Same shape of error as the commitments count: the number was right, the conclusion inverted. |
| **Which vendor roster does BCI maintain?** | **Both.** The directory covers ~every project (~22 companies each, but that includes owner/architect/inspectors). Commitments are real too — see *The commitments bug* below. Keep `vendorSource = either`. |
| **Where is the attendee's company?** | **Nowhere on the attendee.** The record is only `{id, status, login_information:{id, login, name}}`. Procore's UI resolves that column by joining the person to the project directory, so the ingest pulls `/projects/{id}/users` and does the same. Resolution went from **0/60 to 60/60**. An email-domain fallback (`…@jjfloresroofing.co` → "JJ Flores Roofing") covers people missing from the directory, bounded to vendors already on that project. |
| **Does the attendance field parse?** | **Yes** — Procore returns `'Present'`, `'For Distribution Only'`, `'Absent'`, all understood. The 11 "unknown" rows carry **no status field at all** (nobody ticked a box), which is different from an unrecognized value. |

### The commitments bug — and why it read as a fact about the business

Symptom the user hit: switching *vendor source* to **Commitments** emptied every
project's vendor list. The conclusion recorded here at the time — *"BCI does not
use Procore commitments; HTTP 200, zero rows, every project"* — was wrong, and
each step of getting it wrong is worth keeping:

1. `fabric/diagnose_commitments.py` (read-only, 8 endpoint variants per project,
   `prime_contracts` as a control) shows commitments plainly: project **3119932
   returns 20 work orders and 10 purchase orders**, with Procore's `Total` header
   agreeing, on **the exact endpoint the ingest was already calling**.
2. The full 90-project run had in fact ingested **1500 rows** into
   `bronze_vendor_commitments`. So the API call was never the problem.
3. Every one of those rows had an **empty `vendor_name`** — the v1.0 list
   response is slim and doesn't carry `vendor`, and the extraction read only
   `contract["vendor"]`. `silver_vendor_roster` filters
   `WHERE vendor_normalized <> ''`, so all 1500 were dropped.
4. The coverage diagnostic then printed `vendor_rows_commitment: 0`, and **a
   count of rows that had been thrown away was written down as an observation
   about how BCI works.** A run that "succeeds" while discarding its input looks
   exactly like a tenant that has no input.

Fixed by resolving the vendor the same way an attendee's company is —
documented keys → recursive `_deep_company` search → a bounded per-contract
detail call (`COMMITMENT_DETAIL_MAX`, default 600) — plus a one-time per-endpoint
probe of `view=extended`, kept only if it actually yields vendors this default
view didn't. `PULL_COMMITMENTS` is back **on**.

The guard against a repeat is the new **COMMITMENT VENDOR RESOLUTION**
diagnostic: contracts fetched → vendors resolved → roster rows out, side by
side, with the JSON path each vendor was found at. A bronze-in/silver-out gap is
now impossible to mistake for an absence. The coverage diagnostic also refuses
to let a zero stand on its own — it points at that block.

Note also that some contracts are titled `TEMPLATE` / `PO Template` with
`status: Draft`. They are deliberately **not** status-filtered: a template
carries no vendor, so it falls out of the roster on its own, and filtering on
status risks hiding a real sub whose contract hasn't been executed yet.

**Confirmed fixed (2026-09, 88 active projects, 8.5 min, 577 calls):**
1479 contracts fetched → **1407 vendors resolved → 1390 roster rows across 59
projects.** The 72 with no vendor are exactly the TEMPLATE/draft contracts.

**The shape, now that it's known:** the company is at
**`vendor.company.name`** — `vendor` is present but carries no name of its own,
which is why reading `contract["vendor"]["name"]` found nothing. The recursive
search rescued all 1408 of them, but the path is now named explicitly: it keeps
the common case cheap and it returns the **vendor id**, which the deep search
can't. The per-contract detail fallback was measured at **72 calls, 0
recoveries**, so it now stands itself down once the list view has proven it
carries vendors (`detail_worth_trying()`) — kept as the rescue if Procore
changes the shape, without spending ~12% of the nightly API budget confirming
that templates have no vendor.

### Materials (`M…`) and professional-services (`P…`) commitments are excluded from the roster

BCI numbers commitments by what they buy: **`S…` = a sub performing work, `M…` =
a materials purchase, `P…` = professional services** (e.g. `P26TR019-01`, ECS
Southwest, Testing & Inspections). Suppliers and testing firms don't hold a prep
meeting (the safety team's call for `P`), so counting them dragged every
project's percentage down. `silver_vendor_roster` now drops a
(project, vendor) when **every** commitment that vendor has on that project
starts with a prefix in `MATERIALS_COMMITMENT_PREFIXES` (`("M", "P")`).

- **Dropped from BOTH rosters, not just commitments.** Every commitment vendor
  is also in the directory, so removing a supplier only from the commitments
  side would leave it in the default `either` denominator and change nothing.
- **One `S` (or other non-excluded) contract on the job keeps the vendor.** A
  sub with an `S` and an `M` contract is doing work there.
- **No number = not excluded.** An unknown must not hide a vendor.
- **Per project.** A supplier on one job and a sub on another stays on the
  second.
- Computed in SQL from `contract_number`, so it applies to existing bronze rows
  with no re-ingest. The **MATERIALS COMMITMENTS** diagnostic prints contracts by
  first character of their number and how many vendors were dropped: check it
  against the real numbering before trusting the rule.
- A supplier wrongly dropped can be added back as a manual vendor. A prep
  meeting held with a dropped supplier will show in the Review Queue as
  matching no vendor.

### The nightly fetch scope matches what the tracker shows

`SCOPE_MATCHES_TRACKER = True` (default): the ingest fetches only
**course-of-construction** projects, with the same rule as the API's
`activeStageFilter()` (`NOT_COURSE_OF_CONSTRUCTION` is duplicated in both files,
keep them identical). Before this the ingest used a looser "not finished" rule
and fetched **157 projects while the tracker showed ~88**: ~70 Awarded /
Pre-Construction / blank-stage jobs at ~5 calls each, every night, for rows
nobody could see (944 calls a run).

Skipping Awarded / Pre-Construction loses nothing: the meetings list is not
incremental, so the first run after a job flips to Course of Construction pulls
every meeting it ever had. Worst case is one night's lag on the flip. The scope
line now prints the stages fetched and skipped, and the run refuses to continue
if the rule keeps zero projects (a sign Procore's list stopped carrying stage).

A 63-minute run with 54 minutes of 429 waits is NOT a scope problem on its own:
the hourly budget is shared by every notebook on the same Procore app, so check
what else ran in that hour first.

### Which roster to point the tracker at — the numbers, and the trade

`commitment_only: 0`. **Every commitment vendor is also in the project
directory**, so the commitments roster is a strict *subset*, and `either` is
currently identical to `directory`:

| Source | Vendor rows | Projects covered |
|---|---|---|
| Directory (and therefore `either`) | 2362 | 91 |
| Commitments | 1390 | 59 |

So the choice is a real trade, not a coverage bug:

- **`either` / `directory`** — nothing can be hidden, but the denominator carries
  the 972 companies that are owners, architects, inspectors and suppliers. That
  is what drags coverage to ~2% and why the Metrics tab points at *project
  adoption* as the honest headline instead.
- **`commitment`** — the companies actually under contract, which is much closer
  to "who needs a prep meeting". But the 29 active projects with no commitments
  written show an **empty checklist**, which reads as nothing to do rather than
  as unknown.

Left on **`either`** because an empty checklist is the more dangerous failure.
It is a live setting, so it can be flipped from the Settings tab with no deploy
if the safety team would rather have the tighter denominator; the
`not_applicable` override is the other route, and works per vendor.

**The one finding that matters operationally:** across all 88 active projects
there are **63 prep meetings on 10 projects**. Chick-Fil-A Plainfield (23),
Hunting Creek Snack Shack (18) and AEP Eagle Pass (10) are more than four fifths
of them; **78 of 88 active jobs have never held one.** Adoption is the story
this tracker tells first, and most projects will read 0% until the process
spreads — that is the tracker working, not the data being wrong.

Two smaller ones worth keeping:
- **33 of the 63 "prep meetings" had no "prep" in the title** — and the safety
  team confirmed those are pre-contract, kick-off and coordination meetings, not
  preparatory ones. They came in purely on template id. The tracker now takes
  the ~30 the title accepts. ⚠️ Do not read the drop as lost data.
- **19 attendees resolved by email domain rather than the directory join**, and
  1 could not be resolved at all — those people are not in their project's
  Procore directory. Adding them there is the fix; the tracker degrades to title
  matching for them meanwhile.

### ⚠️ What is still NOT verified

Specifically:

1. **The gold + API layers have not run against real rows yet.** Everything above was validated
   at the ingest stage; `build_vendor_gold.py`, the mirror pipeline and the dashboard have only
   been exercised against stubs and synthetic fixtures.
2. ~~The `title_only` match count is unmeasured at scale.~~ **Measured across all 88 active
   projects: 30 both, 33 template-only, 0 title-only.** No meeting has yet matched on title
   alone, so nothing is riding on the weaker signal — but leave `allowTitleMatch` on, since a
   prep meeting built from a different template is exactly what it exists to catch.
3. **`dbo.projects` column assumptions.** Confirmed against `build_gold.py`: it has
   `id, name, project_number, stage, is_active, project_manager, actual_start, projected_finish`
   and **no superintendent column** — the superintendent needs
   `dbo.project_superintendents` → `dbo.superintendents`. An early draft referenced
   `p.superintendent_name` directly, which would have been a *parse* error blanking the entire
   dashboard. Both the `is_active` column and the two superintendent tables are probed once via
   `ensureProjectColumnMeta()` and degrade rather than throw.

---

## The nightly ingest re-pulls only what can change (2026-11-02)

The nightly run was ~450 Procore calls, and ~350 of them re-fetched rosters that had not
changed: project users, directory vendors, work orders and purchase orders for all 88
course-of-construction projects, every night. The meetings list is the only per-project
pull that has to run nightly (it is how new prep meetings are found). Now:

- **Rosters refresh on `ROSTER_REFRESH_WEEKDAY` (Friday, `None` = nightly).** On other
  nights directory vendors and commitments are fetched only for projects new to scope (no
  stored directory rows), `ONLY_PROJECT_IDS`, or `BACKFILL_ALL_HISTORY`; everyone else keeps
  their stored rows through `merge_project_ids`. `roster_refresh_tonight` /
  `roster_fetch_for` are the decision functions. The scope table carries last run's counts
  forward for projects not fetched, so it never reports zero vendors on a skip night.
- **Project users are fetched lazily** (`ensure_project_users`), only when a meeting detail
  call is actually made for that project, which on a warm night is a handful. The table
  merges on the pids fetched.
- **`THROTTLE_SEC` is 0.1** (was 0.25). The low-remaining floor and the 429 handler are the
  real guard.
- **A failed fetch keeps the stored rows.** `request_json` raises a real error (it ended in
  `raise None` after three 429s), the per-table handlers record the pid in `_failed`, and
  `write_delta_merged` drops it from the merge list and refuses the empty-rows + empty-merge
  case that used to overwrite a table with nothing.
- **Bug fixed:** the commitment detail call assigned `request_json`'s `(payload, status)` tuple
  to `detail` and then tested `isinstance(detail, dict)`, so it could never recover a vendor.
  The "72 calls, 0 recoveries" measurement was this bug, not proof about templates.
- **The project list is Active + Inactive as two requests** (`fetch_projects_every_status`,
  copied from Safety-Dash); lowercase `by_status=all` was ignored by Procore.
- `RUN_DIAGNOSTICS = True` guards the ingest's section-9 diagnostics; flip it off to save a
  minute of Spark once the rules are trusted.

Expected warm night: ~100-130 calls instead of ~450. `fabric/test_lean_vendor.py` lifts the
decision functions out of the cell with `ast` and runs them (41 checks); it is the only test,
nothing here has run against Procore yet. **Re-paste the ingest cell** into the scheduled
notebook; the gold cell is unchanged.

## Caching: Fabric is read once per data change, not once per click (2026-11-01)

The capacity throttles during the day, and this app was spending queries on reads whose
answer could not have changed. What it does now, and the keys to know when debugging:

- **Browser cache keyed on the data versions** (`cachedApi` in `dashboard/index.html`).
  Every read the tracker shows is computed from the nightly mirror (`vendor_*`, lands
  ~4 AM) plus the live admin tables (overrides, manual vendors, settings). `GET
  /api/sync-status` reports both as `meta.versions = { mirror, admin }`: `mirror` is the
  newest `_fabric_loaded_at` across the mirrored tables; `admin` is the time of the last
  admin write the answering Function instance handled (`'0'` before any). The tracker,
  Review Queue, metrics and each drilldown are stored in `localStorage` under `vc:<key>`
  with the versions they were fetched under, and served with **no request** while the
  versions still match. Page load = one `sync-status` call (300 s process cache, so one
  small query per instance per 5 minutes) and nothing else on a quiet day. A copy stored
  under an old version is pruned. Nothing is stored on a failed request, every
  `localStorage` access is guarded, and a missing `meta.versions` (an old API build) just
  turns the browser cache off.
- **`fresh=1` is sent by the Refresh button only.** It bypasses and overwrites every
  layer. The project drilldown used to send it on every click, which ran three live
  Fabric queries per open and made the server's 15-minute `project:{id}` cache dead code.
  Metrics chips and the scope select are now served from the cache (keyed per
  months / scope).
- **Every admin write goes through `bustAfterAdminWrite()`** (`api/src/versions.ts`): it
  drops `tracker:`, `metrics:`, `unmatched:`, `coverage` and `project:` on that instance
  and advances the admin version. The write's response carries `meta.versions`, which
  the dashboard adopts (`noteAdminWrite`) so the editor's own next read refetches. A new
  write endpoint that does not call it is a stale-tracker bug.
- **New process caches:** `unmatched:{scope}` 900 s, `coverage` (the Settings tab's
  roster comparison) 900 s, `sync-status` 300 s. Same TTL family as `tracker:` / `metrics:`
  / `project:`.
- **Known limit, unchanged from before:** the admin version is per Function instance. Another
  instance can report an older one and serve its own in-memory copy until that copy's
  TTL (≤ 15 min). The browser cache adds no staleness on top of what the process cache
  already had; a cross-instance counter would cost a query on exactly the path this saves.
- **People typeahead** is debounced 250 ms (it was two queries per keystroke).
- `node scripts/smoke_dashboard.js` asserts both directions: a reload with matching
  versions makes no tracker / Review Queue / drilldown request, and Refresh does. Both
  were confirmed failing with the cache broken each way. The script now finds whichever
  `/opt/pw-browsers/chromium*` build is installed (or `PW_CHROMIUM`).

## Repo layout

```
api/                              SWA managed Azure Functions (v4 node, TypeScript)
  src/index.ts                    registers every functions/*.ts
  src/normalize.ts                the TypeScript copy of normalize_company (see warning above)
  src/cache.ts                    process-level TTL cache; ?fresh=1 bypasses
  src/db/client.ts                mssql pool, SP auth, dead-socket detection + one retry
  src/db/queries.ts               active-project filter, settings, the live resolution query
  src/functions/_shared.ts        ADMIN_EMAILS, requireAdmin, meta() envelope, errorResponse
  src/functions/tracker.ts        GET /api/tracker            project summaries
  src/functions/projectDetail.ts  GET /api/projects/{id}      vendor checklist + meetings
  src/functions/overrides.ts      GET/POST /api/overrides, DELETE /api/overrides/{pid}/{vendor}
  src/functions/manualVendors.ts  POST /api/manual-vendors, DELETE .../{pid}/{vendor}
  src/functions/settings.ts       GET/POST /api/settings      (+ roster coverage numbers)
  src/functions/misc.ts           /api/health, /api/me, /api/sync-status, /api/unmatched-meetings

dashboard/index.html              single file — Projects / Review Queue / Settings + drilldown modal
dashboard/staticwebapp.config.json  MUST be here (app_location): auth, routes, CSP
fabric/ingest_vendor_compliance.py   bronze + silver; prints the four diagnostics
fabric/build_vendor_gold.py          the four gold tables + the matching engine
docs/setup.md                        the deploy runbook — start here for anything operational
```

## API endpoints

| Endpoint | Returns |
|---|---|
| `GET /api/tracker?scope=active\|all` | one row per project: vendor totals, held, outstanding, %, last prep meeting, unmatched count |
| `GET /api/projects/{id}` | that project's vendor checklist (outstanding first) + every prep meeting + the unmatched ones |
| `GET /api/unmatched-meetings?scope=` | the Review Queue |
| `GET /api/settings` · `POST` (admin) | the four settings + live roster-coverage comparison |
| `GET /api/overrides` · `POST` (admin) · `DELETE /{pid}/{vendor}` | the manual overrides |
| `POST /api/manual-vendors` (admin) · `DELETE /{pid}/{vendor}` | vendors not in either Procore roster |
| `GET /api/admin-users` · `POST` (admin) · `DELETE /{email}` | the in-app admin list (renamed from `/api/admins`, which SWA wedged at 404 — see gotchas) |
| `GET /api/people?q=` | typeahead behind the add-admin picker: `dbo.directory_users` when mirrored, else `dbo.superintendents` (names only, marked as un-grantable) |
| `GET /api/me` · `/api/health` · `/api/sync-status` | identity/admin flag, liveness, mirror freshness + `meta.versions` (the browser cache key) |

`?fresh=1` on any read bypasses the in-Function cache and returns `Cache-Control: no-store`.

---

## Known gotchas (inherited — all bit one of the sibling repos already)

- **`mssql`/`tedious` cannot connect to `*.datawarehouse.fabric.microsoft.com`.** Fabric **SQL
  Database** (`*.database.fabric.microsoft.com`) only. Not fixable by any driver option.
- **`Number(null)` is `0`, and that turns "unknown" into a definite claim.** The "Not ingested"
  chip was written as `Number(p.ingested)===0`. The API returns `ingested: null` until
  `dbo.vendor_project_scope` is mirrored — so every project on the board was labelled never-fetched,
  including ones showing 38 vendors and a prep meeting. Check `=== null || === undefined` first, and
  where the UI makes a claim about our own coverage, also refuse to make it about a row that is
  visibly displaying fetched data: a self-contradicting row is worse than no chip.
  ⚠️ **A stub that OMITS a field cannot reproduce this** — `Number(undefined)` is `NaN`, which fails
  the comparison and passes the test. The smoke-test fixture carries an explicit `null` for exactly
  this reason; keep it that way.
- **A count of zero is never evidence on its own.** It is what an empty tenant, a
  permission-filtered endpoint, and a row-dropping filter all look like from the outside. Procore
  list endpoints are permission-filtered (this is how private Observations hid from the safety
  dashboard), and a silver `WHERE x <> ''` will discard a whole ingest without failing. Before
  writing a zero down as a fact, check Procore's **`Total` response header** (`Total > 0` with 0
  rows = withheld, not absent) and compare **bronze rows in against silver rows out**. Both
  checks are built into the ingest now; `fabric/diagnose_commitments.py` does the first ad hoc.
- **Never reference a `dbo.projects` column without probing.** The mirror auto-creates the table,
  so its column set follows whichever `build_gold` ran last; naming a missing column is a parse
  error that blanks the whole dashboard. See `ensureProjectColumnMeta()`.
- **`LIKE '%construction%'` is not "course of construction".** It also matches **"Construction
  Hold"**, **"Post Construction"** and **"Awarded Preconstruction"** (no hyphen). All are excluded
  by `NOT_COURSE_OF_CONSTRUCTION`, kept verbatim in sync with Safety-Dash.
- **Fabric SQL DB has no `TRUNCATE TABLE`** (`Msg 22424`) — pipeline pre-copy scripts must use
  `DELETE FROM` or they silently no-op and the destination stacks a fresh snapshot every night.
- **"Auto create table" is create-if-MISSING, so a widened gold table breaks the Copy.**
  `ErrorCode=SqlColumnNameNotExist … Column 'x' does not exist in the target table` means the
  destination was built from an older gold schema and never altered since; the pre-copy `DELETE`
  empties rows, not columns. Fix: `DROP TABLE IF EXISTS dbo.<the one named>;` and re-run — the
  four mirrored tables are pure mirrors, rebuilt in full from the lakehouse. 🛑 Never drop
  `vendor_settings` / `vendor_prep_overrides` / `vendor_manual_roster`: they are API-managed,
  outside the pipeline by design, and hold the only data here that exists nowhere else.
  (Making the pre-copy script a `DROP` would self-heal this, at the cost of rebuilding the table
  nightly and a brief window where reads find nothing — not worth it for a once-per-schema-change
  problem, so the convention stays `DELETE`.)
- **SWA can wedge a function NAME across deploys — the symptom is a permanent 404.**
  `/api/admins` 404'd in production while `dist/functions/admins.js` was in the build,
  `index.ts` imported it, and every other route worked. The sibling intranet hit the identical
  thing (`admin-users` → `permissions`); the only fix that worked there was renaming **the
  function name AND the route together** to force a fresh registration. Reusing the broken name
  does not clear it. This repo's admin endpoints are now `adminUsers` / `admin-users` — do not
  rename them back. ⚠️ Note SWA also answers **404, not 403**, when a route's `allowedRoles`
  don't match, so check `staticwebapp.config.json` before concluding it's a wedge.
- **A 404 from our own API is a deploy problem, and the UI now says so.** "Request failed (404)"
  reads as a user error and sent someone hunting for a bad email address. `api()` turns a bodyless
  404 into "this endpoint isn't in the deployed API — re-deploy, then retry".
- **SWA caps a deployment at ~15,000 files**, and the error is the opaque "Failure during content
  distribution". Count files, not bytes; `.funcignore` does *not* shrink what SWA zips. This API
  has 2 runtime deps to stay well clear — check any new dependency's file count first.
- **Idle pools die.** This app is read a few times a day, so its pool sits idle for hours;
  `client.ts` detects connection-shaped errors, resets the pool and retries once.
- **Notebook cell drift** — edits to `fabric/*.py` don't reach pasted notebook cells. Re-paste.

## Next steps

1. Run the ingest and **read the four diagnostics** — they decide the vendor source, whether the
   template-id filter can be tightened, and whether the attendee shape guesses were right.
2. Build gold, create the 4-activity mirror pipeline, stand up the SWA (`docs/setup.md`).
3. Set the vendor source from the coverage numbers.
4. Work the Review Queue down; it's the honest measure of how much the tracker can't see.

**Branch this session:** `claude/vendor-compliance-tracker-ftzygj`.
