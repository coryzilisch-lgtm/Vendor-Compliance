# ============================================================
# Fabric Notebook Cell: VENDOR COMPLIANCE INGESTION (bronze + silver)
# ------------------------------------------------------------
# Feeds the Prep-Phase Meeting Tracker. Four pulls, one project loop, in this
# order (the rosters must be built BEFORE meetings — see #4):
#
#   1. Project people  <- GET /rest/v1.0/projects/{id}/users
#                         The attendee -> company bridge. A meeting attendee
#                         carries ONLY {id, status, login_information:{id, login,
#                         name}} — there is no company on it. Procore's UI fills
#                         that column by joining the person against the project
#                         directory, so this does the same.
#   2. Vendor roster A <- GET /rest/v1.0/work_order_contracts?project_id={id}
#                         + /rest/v1.0/purchase_order_contracts   (commitments)
#   3. Vendor roster B <- GET /rest/v1.1/projects/{id}/vendors     (directory)
#   4. Prep meetings   <- GET /rest/v1.1/projects/{id}/meetings   (list, then
#                         detail ONLY for meetings that look like prep meetings —
#                         this is what keeps the run to minutes rather than the
#                         hours an all-meetings detail pull takes)
#
# BOTH vendor rosters are ingested on purpose. Which one drives the tracker's
# checklist is a dashboard setting (`vendorSource`), not a decision baked in here.
#
# LEAN NIGHTLY (Nov 2026). Rosters (#2, #3) are re-fetched only on
# ROSTER_REFRESH_WEEKDAY or for projects new to scope; people (#1) only for a
# project that needs a meeting DETAIL call; the meetings LIST (#4) every night
# for every in-scope project, because it is the only thing that finds a new
# prep meeting. A failed fetch keeps that project's stored rows. Section 9's
# diagnostics sit behind RUN_DIAGNOSTICS.
#
# CORRECTED 2026-09. An earlier note here said "BCI does NOT use Procore
# commitments". That was wrong, and it was wrong in a way worth keeping written
# down. Commitments exist — project 3119932 alone returns 20 work orders and 10
# purchase orders, with Procore's Total header agreeing — and this file was
# already calling the right endpoint. What actually happened: the contract's
# vendor name came back empty on every row, the silver roster drops rows with an
# empty vendor, and the resulting zero in the coverage diagnostic got read as a
# fact about the business rather than a bug in the extraction.
#
# Both rosters are pulled, the vendor is now resolved the same way an attendee's
# company is (documented keys -> recursive search -> per-contract detail call),
# and a COMMITMENT VENDOR RESOLUTION diagnostic reports bronze-in vs roster-out
# so that specific misreading can't happen again.
#
# FULLY STANDALONE. Belongs in its OWN notebook — it mints its own Procore token
# from Key Vault and fetches its own project list, so it does not depend on the
# main Procore ingestion notebook having run. (If it IS pasted into a notebook
# where that cell already ran, it reuses that token manager instead of minting a
# second one.) Keeping it separate means a vendor-tracker failure can never take
# down the safety dashboard's nightly run, and vice versa.
#
# Writes:
#   bronze_vendor_meeting_summaries      bronze_vendor_meeting_details
#   bronze_vendor_meeting_attendees      bronze_vendor_commitments
#   bronze_vendor_directory              bronze_vendor_project_users
#   bronze_vendor_sync_errors
#   silver_vendor_prep_meetings          silver_vendor_prep_attendees
#   silver_vendor_roster
#
# Cell 1 of 2. Cell 2 is build_vendor_gold.py. Then run the mirror pipeline.
# ============================================================

import json
import re
import time
import requests
from datetime import datetime, timezone
from pyspark.sql.types import StructType, StructField, StringType, TimestampType
from pyspark.sql.functions import current_timestamp, lit

# ============================================================
# 1. Config
# ============================================================

# ---- Which meetings are "preparatory meetings" ------------------------------
# BCI creates these from the Procore meeting template at
#   .../tools/meetings/create/383995
# but the superintendent retitles each one with the vendor's name, so titles are
# free-text and inconsistent in the real data:
#
#   "Preparatory Meeting - ZIP"                        <- the common shape
#   "Preparatory Meeting- East and Westbrook"          <- no space before the dash
#   "FDG Prep phase meeting - Blake Daher"
#   "Clark FDG assignment - Preparatory Meeting Agenda"
#
# Every one of them contains "prep", so that substring is the filter. It is
# applied to the LIST response, so we only pay for a detail call on meetings that
# already look like prep meetings.
PREP_TITLE_PATTERNS = [r"\bprep"]          # case-insensitive regex, ANY match wins

# ⚠️ Titles that name a DIFFERENT kind of meeting, checked after the include
# test above. This exists because template id 383995 turned out not to mean
# "this is a preparatory meeting": the team creates pre-contract, kick-off and
# coordination meetings from the same template and retitles them, so the
# template swept all of those in. The safety team's rule is literal — only
# preparatory meetings count — and the TITLE is what carries that.
#
# Applied to the whole title, so a vendor genuinely called "Coordination
# Systems" on an otherwise-valid prep meeting would be excluded too. That has
# not happened in this tenant, and the PREP TITLE EXCLUSIONS diagnostic prints
# every title dropped here, so it would be visible rather than silent.
PREP_TITLE_EXCLUDE = [
    r"pre[\s-]*contract", r"kick[\s-]*off", r"coordination",
    r"pre[\s-]*construction", r"precon\b", r"owner[\s-]*architect", r"\boac\b",
    r"progress\s+meeting", r"toolbox", r"safety\s+meeting",
]
PREP_MEETING_TEMPLATE_ID = 383995          # from the create URL

# ---- How a meeting is identified as a prep meeting --------------------------
#   "title"              (default) the title says "prep"/"preparatory" and does
#                        not name a different meeting type. THE RULE.
#   "template_or_title"  UNION with template id 383995. Most complete, and
#                        wrong here — see below.
#   "template"           template id only.
#
# ⚠️ THE TEMPLATE ID DOES NOT MEAN "THIS IS A PREPARATORY MEETING", and reading
# it that way is the mistake this setting has already made twice.
#
# The first version used the title. A 20-project sample then showed template
# 383995 on 10 meetings where the title found only 3, and that was written up as
# "the template is strictly better than the title heuristic" — so the default
# became the union. What the sample actually showed is that the team creates
# OTHER meetings from the same template and retitles them: the seven the title
# "missed" were pre-contract, kick-off and coordination meetings. The number was
# right and the conclusion inverted, exactly like the commitments count.
#
# The safety team's rule is literal: only preparatory meetings. The title is the
# only thing in the data that carries that distinction, so the title is the
# rule and the template id is now diagnostic only.
#
# (An even earlier version had a PREP_REQUIRE_TEMPLATE_ID flag that AND-ed the
# two tests, which returned the intersection and made things worse. Union and
# intersection were both wrong because the premise was.)
PREP_MATCH_MODE = "title"

# Candidate keys that might carry the template id on a meeting record. Procore's
# meetings API is not consistent about this across tenants, so we probe several
# and report which (if any) actually appeared.
TEMPLATE_ID_FIELDS = [
    "meeting_template_id", "template_id", "meeting_template",
    "source_meeting_template_id", "origin_id",
]

# 0.1 s (was 0.25, Nov 2026). The fixed sleep was ~2 minutes of a ~450-call
# night spent doing nothing; the RATE_LIMIT_FLOOR pause below and the 429
# handler in request_json are what actually protect the budget.
THROTTLE_SEC = 0.1
MEETINGS_PER_PAGE = 100
# The project directory runs ~200 companies on a busy job; 1000/page turns that
# from three calls into one. Same trick that gave the incidents ingest its
# biggest speedup.
VENDOR_PAGE_SIZE = 1000
VENDOR_TEST_LIMIT = None       # None = every project in scope; set a number to test

# ---- Rate limiting ----------------------------------------------------------
# Pause only when the budget is genuinely almost gone. Procore's window here
# resets every few seconds, so `remaining` hovers near its floor during a busy
# run — a high threshold makes the ingest sleep on nearly every call for no
# reason. The 429 handler is the real backstop.
RATE_LIMIT_FLOOR     = 3
RATE_LIMIT_MAX_SLEEP = 90      # never block longer than this on one call

_stats = {"calls": 0, "sleep": 0.0, "pauses": 0, "remaining": None}

# Diagnostics collected during the run and printed at the end.
_prep_source   = {}   # how each prep meeting was identified (template vs title)
_company_paths = {}   # which JSON path yielded each attendee's company
_attendee_keys = {}   # top-level keys seen on attendee objects
_endpoint_status = {} # (endpoint, http status) -> count, to tell 403 from empty
_withheld = {}        # endpoint -> projects where Total exceeded the rows returned
_last_total = {"value": None}  # Procore's Total header from the most recent response
_last_status = {}     # endpoint label -> the status code its last call returned
_date_key_samples = {}  # date-ish keys actually present on meeting records
_commitment_paths = {}  # which JSON path yielded each commitment's vendor
_commitment_view  = {}  # endpoint -> the `view` param that actually carries vendors
_commitment_stats = {"rows": 0, "with_vendor": 0, "via_detail": 0, "detail_calls": 0}

# ---- What to pull -----------------------------------------------------------
PULL_MEETINGS    = True
# ⚠️ An earlier run concluded "BCI writes no subcontracts in Procore" from empty
# 200s and turned this off. That was WRONG, and the way it was wrong is worth
# remembering: commitments DO exist (project 3119932 alone has 20 work orders and
# 10 purchase orders, and Procore's Total header agrees), the ingest was already
# calling the right endpoint, and 1500 rows really did land in
# bronze_vendor_commitments. They then vanished in the silver build, because the
# vendor name came back empty on every one of them and the roster's
# `WHERE vendor_normalized <> ''` filter dropped the lot. A wrong number in a
# coverage diagnostic got read as a fact about the business.
#
# So: back ON, with the vendor now resolved the same way an attendee's company
# is — documented keys first, then a recursive search, then a per-contract detail
# call — and with a diagnostic that reports how many commitment rows carry a
# usable vendor, so a silent drop can't be mistaken for an absence again.
PULL_COMMITMENTS = True        # work order + purchase order contracts

# ---- Commitments that are not vendors who need a prep meeting ---------------
# BCI numbers commitments by what they buy:
#   S...  a subcontractor performing work on site       -> needs a prep meeting
#   M...  a materials purchase (supplier)               -> excluded
#   P...  professional services, e.g. testing & inspections (ECS Southwest)
#                                                        -> excluded (safety team's call)
# Counting suppliers and testing firms made every project's percentage read
# low. A vendor is dropped from a project's roster when EVERY commitment it has
# on that project starts with one of these prefixes. A vendor holding even one
# other contract (an S) on the job is doing work there and stays.
#
# The drop applies to BOTH rosters, on purpose. Every commitment vendor is also
# in the project directory (commitment_only = 0), so removing a supplier only
# from the commitments side would leave it in the default `either` denominator
# through the directory and change nothing.
#
# Matched on the contract NUMBER, case-insensitive, after leading whitespace.
# A contract with no number is never excluded: an unknown must not hide a
# vendor. The MATERIALS COMMITMENTS diagnostic prints the prefixes seen so the
# rule can be checked against the real numbering.
MATERIALS_COMMITMENT_PREFIXES = ("M", "P")
# Procore's list endpoints return a slim contract record. When the vendor isn't
# on it, fall back to GET /{path}/{id}, bounded so a tenant with thousands of
# contracts can't turn one run into thousands of extra calls. The view probe
# below usually makes this unnecessary after the first project.
# MEASURED 2026-09: once the list shape is right, this yields nothing — 72
# detail calls, 0 vendors recovered, because the contracts it fires on are the
# TEMPLATE / Draft ones that genuinely have no vendor. So it now switches itself
# off after the list view has proven itself (see `detail_worth_trying`), which
# keeps it as the rescue if Procore changes the shape without costing ~12% of
# the run's API budget every night for nothing.
COMMITMENT_DETAIL_LOOKUP = True
COMMITMENT_DETAIL_MAX    = 600
# ...but only until this many contracts have been seen with this share of them
# resolving straight from the list.
COMMITMENT_DETAIL_STANDDOWN_AFTER = 25
COMMITMENT_DETAIL_STANDDOWN_RATE  = 0.8
PULL_DIRECTORY   = True        # project directory vendor list
# The attendee -> company bridge. A meeting attendee carries only a person id
# and an email, so the company has to come from the project directory people
# list. Turning this off leaves title matching as the only signal.
PULL_PROJECT_USERS = True

# ---- Project scope ----------------------------------------------------------
# Mirrors ingest_safety.py: build scope from the FULL project list so completed
# jobs keep their prep-meeting history.
#
# ⚠️ Do NOT set INCLUDE_ALL_PROJECTS = False to cheapen the run. The bronze write
# is a full mode("overwrite"), so narrowing the scope DELETES every out-of-scope
# project's rows. Use SKIP_COMPLETED_PROJECTS instead — it narrows what gets
# re-fetched while carrying skipped projects' rows forward via a project-level
# merge.
INCLUDE_ALL_PROJECTS = True
PROJECTS_SINCE       = "2024-01-01"

# ---- Only pull jobs the tracker can actually display ------------------------
# THIS IS THE SETTING THAT CONTROLS RUNTIME. The tracker is a *current*
# operational checklist: it shows Course-of-Construction projects, and a prep
# meeting on a job that finished last year is never scored. Pulling the full
# 2024-forward history therefore spends ~4 API calls per project on ~170
# projects whose rows nothing will ever read.
#
# True  => keep only projects Procore still marks active AND whose stage isn't
#          finished/pre-construction. Typically cuts ~245 projects to ~70 and
#          the run from hours to minutes.
# False => the full PROJECTS_SINCE window. Use for a one-off historical
#          backfill, or if you later want the tracker's "All projects" scope to
#          have real data behind it.
#
# Safe to flip either way: it only narrows what gets FETCHED. Rows for projects
# outside the scope are preserved by the project-level merge (merge_ids below),
# exactly like SKIP_COMPLETED_PROJECTS.
ACTIVE_PROJECTS_ONLY = True

# ---- One-time historical backfill -------------------------------------------
# Set True for a single run to pull every project back to PROJECTS_SINCE
# (2024-01-01), then set it back to False. It simply forces
# ACTIVE_PROJECTS_ONLY off for that run and says so loudly, so the intent is
# recorded rather than left as a flipped flag someone finds later and "fixes".
#
# Safe to run once and forget: the nightly active-only run narrows scope, and
# narrowing sets merge_ids, so the finished 2024-25 projects keep their rows
# instead of being deleted. That is what makes "pull the history once" work at
# all — verify write_delta's merge branch before changing it.
BACKFILL_ALL_HISTORY = False

# ---- Which projects get fetched each night -----------------------------------
# SCOPE_MATCHES_TRACKER = True (default): fetch exactly the projects the tracker
# SHOWS — Course of Construction, same rule as the API's activeStageFilter() and
# the Safety Dashboard. Measured 2026-10: the looser rule below fetched 157
# projects while the tracker showed ~88, so ~70 jobs cost ~5 calls each, every
# night, for rows nobody could see (~944 calls a run instead of ~500).
#
# What it costs: Awarded / Pre-Construction jobs are no longer pulled until the
# stage flips. Nothing is lost when it does — the meetings LIST is not
# incremental, so the first run after the flip fetches every meeting the job has
# ever had, including prep meetings held while it was Awarded. Worst case is one
# night's lag on the day of the flip.
#
# False = the old rule: anything not finished/dead/paused (FINISHED_STAGE_HINTS),
# which includes Awarded, Pre-Construction and blank-stage jobs.
SCOPE_MATCHES_TRACKER = True

# ⚠️ Kept in step with NOT_COURSE_OF_CONSTRUCTION in api/src/db/queries.ts. A
# stage must contain "construction" and none of these. Each is a trap for a
# naive "contains construction" test: "Awarded Preconstruction", "Construction
# Hold", "Post Construction".
NOT_COURSE_OF_CONSTRUCTION = [
    "pre-construction", "preconstruction", "pre construction",
    "post-construction", "postconstruction", "post construction",
    "hold",
    "closeout", "close out", "complete",
]

# The old, looser rule (SCOPE_MATCHES_TRACKER = False): stage strings that mean
# the job will never need a prep meeting again — finished, dead, or paused.
FINISHED_STAGE_HINTS = [
    "post construction", "post-construction", "postconstruction",
    "closeout", "close out", "complete", "warranty",
    "final payment",             # "Waiting on Final Payment" — work is done
    "hold",                      # "Construction Hold" — paused mid-flight
    "bidding", "lost", "pending",
]

SKIP_COMPLETED_PROJECTS = False
COMPLETED_GRACE_DAYS    = 120

# ---- Don't re-fetch what can't have changed ---------------------------------
# THE NIGHTLY COST IS THE DETAIL CALL. The meetings LIST is one call per project
# and unavoidable; a prep meeting's DETAIL is one call each, and a meeting that
# already happened is not going to change. Without this, every nightly run
# re-downloads the entire back catalogue to rebuild rows identical to the ones
# already in bronze — and after a 2024 backfill that is hundreds of calls a
# night to learn nothing.
#
# So: keep the detail + attendee rows already in bronze and re-fetch only what
# is new or genuinely changed. Two independent tests, either one is enough:
#
#   1. `updated_at` on the LIST record matches what we stored. Exact, and the
#      preferred path — Procore bumps it on any edit.
#   2. The meeting happened more than REUSE_SETTLED_AFTER_DAYS ago. The
#      fallback for a tenant whose list response omits updated_at, and the
#      thing that makes a 2024 backfill cheap to carry. It IS a trade: someone
#      editing the attendee list of a year-old meeting won't be picked up until
#      a full sweep. Set REUSE_MEETING_DETAILS = False occasionally (monthly,
#      say) to re-read everything — same pattern as ingest_safety's full sweep.
REUSE_MEETING_DETAILS   = True
REUSE_SETTLED_AFTER_DAYS = 45

# ⚠️ BUMP THIS whenever attendee company resolution changes — the directory
# join, the email-domain fallback, normalize_company, attendance parsing, any of
# it. Cached rows carry the version they were built with, and a mismatch
# re-fetches them. Without it, an improvement to resolution would silently apply
# only to meetings held since the improvement, and the older ones would keep
# whatever the old code decided — the kind of split-brain that is very hard to
# see and very easy to mistake for bad data.
#   1: original      2: directory join + email-domain fallback
#   3: title-only prep rule (2026-09)
#   4: agenda-vs-minutes state on each meeting (2026-09) — cached rows predate
#      the field, so they must be re-read once for the Review Queue to be able
#      to separate "no attendance taken" from "no attendance possible yet"
ATTENDEE_RESOLUTION_VERSION = 4

# ---- Project numbers that are never real jobs -------------------------------
# `BB-26-050` and friends are budget / bid-board records, not jobs anyone holds
# a preparatory meeting on. Excluded from the scope so the run doesn't spend ~5
# API calls each on them, and excluded again in the API so the rule applies to
# rows already in the database without waiting for a re-ingest.
#
# ⚠️ Duplicated in `api/src/db/queries.ts` (EXCLUDED_PROJECT_NUMBER_PREFIXES).
# Keep the two lists the same.
#
# Matched as prefix-plus-separator (`BB-…`, `BB …`), NOT a bare startswith, so a
# real job numbered `BBQ-14` isn't swept up with them.
EXCLUDED_PROJECT_NUMBER_PREFIXES = ["BB"]

# ---- Targeted re-ingest -----------------------------------------------------
# Non-empty => pull ONLY these projects and merge them back over the existing
# bronze rows (every other project is preserved). Set back to [] when done.
ONLY_PROJECT_IDS = []          # e.g. [3408160, 3078043]

# ---- Roster refresh cadence (Nov 2026) --------------------------------------
# The directory vendor list, work orders and purchase orders of a project
# change rarely, but they were re-fetched for every in-scope project every
# night: 3 of the ~5 calls per project, ~80% of the run, for rows identical to
# the ones already in bronze. They are now refreshed in full on ONE weekday
# (Mon=0 ... Fri=4, Sun=6; None = every night, the old behaviour). On the other
# nights only projects NEW to scope (no rows in bronze_vendor_directory yet),
# ONLY_PROJECT_IDS and BACKFILL_ALL_HISTORY runs fetch their rosters; everyone
# else keeps their stored rows through the project-level merge, and the
# email-domain fallback reads the stored vendor names instead.
#
# The meetings LIST is still pulled every night for every in-scope project.
# That is the one call that discovers a new prep meeting and it cannot be
# cached; it is the irreducible floor of the run.
ROSTER_REFRESH_WEEKDAY = 4

# Project directory PEOPLE (the attendee -> company bridge) are fetched lazily
# (Nov 2026): only for a project the moment a meeting DETAIL call is about to be
# made for it, since that is the only thing the map is used for. On a warm
# night with every prep meeting cached that is zero users calls instead of one
# per project. Projects not fetched keep their stored rows.

# Section 9 (the run-end diagnostics: coverage, template ids, attendee shapes,
# commitment resolution, materials prefixes, detail-call reuse, prep title
# exclusions, meeting state) is ~15 Spark jobs that only print. True keeps
# them, as before; set False on a scheduled run once they have answered their
# questions. The totals and API lines above section 9 always print.
RUN_DIAGNOSTICS = True

# ---- The general contractor --------------------------------------------------
# Attendees from this company are BCI's own people, never "the vendor". Matched
# case-insensitively after normalization, so "Buffalo Construction, Inc." and
# "Buffalo Construction Inc" both land here.
GC_COMPANY_NAMES = ["buffalo construction"]

run_started_at = datetime.now(timezone.utc).isoformat()

# ============================================================
# 2. Bootstrap auth (reuse the main cell when present)
# ============================================================
_g = globals()
if all(k in _g for k in ["get_token", "auth_headers", "company_id", "PROCORE_API_BASE_URL"]):
    print("Reusing token manager from the main ingestion cell.")
else:
    print("Bootstrapping auth from Key Vault...")
    vault_url = "https://kv-dataplatform-bci.vault.azure.net/"
    client_id     = notebookutils.credentials.getSecret(vault_url, "procore-client-id-new")
    client_secret = notebookutils.credentials.getSecret(vault_url, "procore-client-secret-new")
    company_id    = notebookutils.credentials.getSecret(vault_url, "procore-company-id")
    PROCORE_API_BASE_URL   = "https://api.procore.com"
    PROCORE_LOGIN_BASE_URL = "https://login.procore.com"
    REQUEST_TIMEOUT_SECONDS = 120

    _token = {"value": None, "exp": 0.0}

    def get_token(force=False):
        if not force and _token["value"] and time.time() < _token["exp"] - 300:
            return _token["value"]
        resp = requests.post(
            f"{PROCORE_LOGIN_BASE_URL}/oauth/token",
            data={"grant_type": "client_credentials",
                  "client_id": client_id, "client_secret": client_secret},
            headers={"Content-Type": "application/x-www-form-urlencoded"},
            timeout=REQUEST_TIMEOUT_SECONDS)
        resp.raise_for_status()
        j = resp.json()
        _token["value"] = j["access_token"]
        _token["exp"]   = time.time() + int(j.get("expires_in", 7200))
        print(f"Procore token refreshed; valid ~{int(j.get('expires_in', 7200)) // 60} min")
        return _token["value"]

    def auth_headers():
        return {"Authorization": f"Bearer {get_token()}",
                "Procore-Company-Id": str(company_id),
                "Content-Type": "application/json"}

    get_token()

REQUEST_TIMEOUT_SECONDS = _g.get("REQUEST_TIMEOUT_SECONDS", 120)

# ============================================================
# 3. HTTP helpers (401 refresh, 429 backoff, rate-limit pacing)
# ============================================================
MAX_RETRIES = 3
RETRY_SLEEP_SECONDS = 5


def safe_json_dumps(value):
    try:
        return json.dumps(value, default=str)
    except Exception:
        return json.dumps(str(value))


def request_json(url, params=None, allow_404=True):
    """Single GET. Returns (payload, status). Never raises on 403/404 — a project
    with the tool disabled is normal and must not abort the whole run."""
    last_exc, response = None, None
    for attempt in range(1, MAX_RETRIES + 1):
        try:
            time.sleep(THROTTLE_SEC)
            response = requests.get(url, headers=auth_headers(), params=params,
                                    timeout=REQUEST_TIMEOUT_SECONDS)
            if response.status_code == 401:
                get_token(force=True)
                if attempt < MAX_RETRIES:
                    continue
            if response.status_code == 429:
                reset_ts = int(response.headers.get("X-Rate-Limit-Reset", 0))
                wait = max(10, reset_ts - time.time()) + 3
                # Count this against the pause budget. An earlier version didn't,
                # so a run that spent 21 of its 28 minutes asleep on one 429
                # cheerfully reported "5% of the run" — the single most
                # misleading number the ingest produced.
                _stats["sleep"] += wait
                _stats["pauses"] += 1
                print(f"    429 — hourly budget exhausted, sleeping {wait/60:.1f} min "
                      f"until the window resets...")
                time.sleep(wait)
                continue
            if allow_404 and response.status_code in (403, 404):
                # Tool not enabled / no permission on this project. Not an error.
                return None, response.status_code
            if response.status_code in (500, 502, 503, 504) and attempt < MAX_RETRIES:
                time.sleep(RETRY_SLEEP_SECONDS * attempt)
                continue
            response.raise_for_status()

            # Proactive pacing so a long run never bursts into continuous 429s.
            #
            # The threshold is deliberately LOW. Procore's window here resets
            # every few seconds, not hourly, so `remaining` sits near its floor
            # for most of a busy run — an earlier version tripped at <= 15 and
            # added a +3s buffer, which made it sleep on nearly every call and
            # turned a ~10 minute run into an all-day one. We now only pause when
            # the budget is genuinely almost gone, sleep exactly to the reset,
            # and let the 429 handler above be the real backstop.
            _last_total["value"] = response.headers.get("Total", response.headers.get("total"))
            remaining = int(response.headers.get("X-Rate-Limit-Remaining", 999))
            reset_ts  = int(response.headers.get("X-Rate-Limit-Reset", 0))
            _stats["calls"] += 1
            _stats["remaining"] = remaining
            if remaining <= RATE_LIMIT_FLOOR and reset_ts > 0:
                wait = min(max(0.0, reset_ts - time.time()) + 1, RATE_LIMIT_MAX_SLEEP)
                _stats["sleep"] += wait
                _stats["pauses"] += 1
                # Only narrate a genuinely long pause; the short ones are normal
                # and printing each one buries the progress lines.
                if wait >= 10:
                    print(f"    rate limit floor ({remaining} left) — sleeping {wait:.0f}s...")
                time.sleep(wait)
            return (response.json() if response.text else None), response.status_code
        except Exception as e:
            last_exc = e
            if attempt < MAX_RETRIES:
                time.sleep(RETRY_SLEEP_SECONDS * attempt)
    # Three 429s (or 401s) in a row exhaust the attempts without an exception,
    # so this used to be `raise None`, a TypeError. Raise something that says
    # what happened; the per-project handler keeps that project's stored rows.
    raise last_exc or RuntimeError(
        f"Procore request gave up after {MAX_RETRIES} attempts "
        f"(last status {response.status_code if response is not None else 'none'}): {url}")


def _note_status(label, status, total=None, returned=None):
    # Remember the most recent status per endpoint so the per-project coverage
    # row below can say WHY a project came back with no vendors. A 403 on an old
    # job (the service account was removed from its directory) and a genuine
    # empty roster are indistinguishable without this.
    _last_status[label] = status
    key = (label, status)
    _endpoint_status[key] = _endpoint_status.get(key, 0) + 1
    # Procore's `Total` header is the full server-side count. When it exceeds
    # what we were handed, rows are being WITHHELD by tool permissions rather
    # than being absent — the same failure mode that hid private Observations
    # from the safety dashboard. Recording it here means an empty result can
    # never again be mistaken for an empty dataset.
    if total is not None and returned is not None:
        try:
            t = int(total)
        except (TypeError, ValueError):
            return
        if t > returned:
            _withheld[label] = _withheld.get(label, 0) + 1


def get_paginated(url, params=None, per_page=100, max_pages=100, label=None):
    """Follow pages until a short page comes back. Handles both v1.x bare arrays
    and v2.0 {"data": [...]} envelopes."""
    out, page = [], 1
    base = dict(params or {})
    while page <= max_pages:
        payload, status = request_json(url, {**base, "page": page, "per_page": per_page})
        if label and page == 1:
            chunk0 = payload.get("data") if isinstance(payload, dict) else payload
            _note_status(label, status, _last_total.get("value"),
                         len(chunk0) if isinstance(chunk0, list) else 0)
        if payload is None:
            break
        chunk = payload.get("data") if isinstance(payload, dict) else payload
        if not isinstance(chunk, list):
            chunk = [chunk] if chunk else []
        out.extend(chunk)
        if len(chunk) < per_page:
            break
        page += 1
    return out


def write_delta(rows, table_name, empty_cols=None, merge_project_ids=None):
    """Overwrite `table_name` with `rows`.

    When merge_project_ids is supplied we are in targeted/skip mode: keep every
    row whose project_procore_id is NOT in that list and replace only the ones we
    actually re-fetched. Without it a narrowed scope would silently delete every
    out-of-scope project's history.
    """
    print(f"  writing {table_name}: {len(rows)} rows"
          + (f" (merging {len(merge_project_ids)} projects)" if merge_project_ids else ""))

    if not rows and not merge_project_ids:
        if empty_cols:
            schema = StructType([StructField(c, StringType(), True) for c in empty_cols]
                                + [StructField("_fabric_loaded_at", TimestampType(), True)])
            (spark.createDataFrame([], schema).write.mode("overwrite")
                 .format("delta").option("mergeSchema", "true").saveAsTable(table_name))
        return

    keys = []
    for r in rows:
        for k in r.keys():
            if k not in keys:
                keys.append(k)
    if not keys:
        keys = list(empty_cols or ["project_procore_id"])

    schema = StructType([StructField(str(k), StringType(), True) for k in keys])
    string_rows = [{k: (None if r.get(k) is None else str(r.get(k))) for k in keys} for r in rows]

    new_df = (spark.createDataFrame(string_rows, schema=schema)
              .withColumn("_fabric_loaded_at", current_timestamp())
              .withColumn("_notebook_run_started_at", lit(run_started_at))
              .withColumn("_source_system", lit("procore"))
              .withColumn("_company_id", lit(str(company_id))))

    if merge_project_ids and spark.catalog.tableExists(table_name):
        keep_ids = [str(p) for p in merge_project_ids]
        existing = spark.table(table_name)
        if "project_procore_id" in existing.columns:
            kept = existing.filter(~existing.project_procore_id.isin(keep_ids))
            new_df = kept.unionByName(new_df, allowMissingColumns=True)

    (new_df.write.mode("overwrite").format("delta")
        .option("mergeSchema", "true").saveAsTable(table_name))


# ============================================================
# 4. Field-plucking helpers
#
# Procore returns the same logical field under different keys depending on the
# endpoint version and how the tenant is configured, so everything below probes
# a list of candidates rather than assuming one shape. Every record also keeps
# its raw JSON, so a shape we guessed wrong is recoverable without re-ingesting.
# ============================================================

def pick(d, *keys, default=None):
    """First non-empty value among `keys` on dict `d`."""
    if not isinstance(d, dict):
        return default
    for k in keys:
        v = d.get(k)
        if v not in (None, "", [], {}):
            return v
    return default


def pick_name(value):
    """A Procore association is sometimes a nested object, sometimes a bare
    string. Return the display name either way."""
    if isinstance(value, dict):
        return pick(value, "name", "company_name", "display_name", "title", "label")
    if isinstance(value, str):
        return value
    return None


LEGAL_SUFFIX_TOKENS = {
    "llc", "lc", "inc", "incorporated", "co", "corp", "corporation", "company",
    "ltd", "limited", "lp", "llp", "plc", "pllc", "pc", "pa",
}


def normalize_company(name):
    """Canonical form used to match a vendor to a meeting attendee's company.

    Lowercase, ampersand spelled out, punctuation dropped, whitespace collapsed,
    and trailing legal-entity tokens removed — so "Verastegui Brothers Masonry,
    LLC" and "Verastegui Brothers Masonry" collapse to the same key.

    Deliberately does NOT strip industry words like "construction", "masonry" or
    "services": those are what actually distinguish two vendors from each other,
    and stripping them merges companies that are genuinely different.

    ⚠️ This function is mirrored in build_vendor_gold.py. If you change the rules
    here, change them there too — the gold matcher compares keys produced by
    both, and a silent divergence shows up as every vendor reading "not held".
    """
    if not name:
        return ""
    s = str(name).lower()
    s = s.replace("&", " and ")
    # Periods are DELETED, not turned into spaces, so "L.L.C." collapses to "llc"
    # and gets stripped as a suffix. Turning them into spaces gives "l l c" —
    # three tokens that survive the strip, which made "Smith & Sons, L.L.C." and
    # "Smith and Sons LLC" two different vendors. Safe for "St. Louis": the
    # following space survives.
    s = s.replace(".", "")
    s = re.sub(r"[^a-z0-9 ]+", " ", s)
    s = re.sub(r"\s+", " ", s).strip()
    tokens = s.split()

    def strip_trailing():
        while tokens and tokens[-1] in LEGAL_SUFFIX_TOKENS:
            tokens.pop()

    strip_trailing()

    # Rescue an already-space-separated acronym ("Smith L L C") the period fix
    # above wouldn't have seen.
    i = len(tokens)
    while i > 0 and len(tokens[i - 1]) == 1:
        i -= 1
    if i < len(tokens) and "".join(tokens[i:]) in LEGAL_SUFFIX_TOKENS:
        del tokens[i:]
        strip_trailing()

    return " ".join(tokens)


GC_NORMALIZED = {normalize_company(n) for n in GC_COMPANY_NAMES}
# Email domains belonging to the general contractor, derived from the same list
# so there is one place to edit.
GC_EMAIL_STEMS = {n.replace(" ", "") for n in GC_NORMALIZED if n}


def is_gc_email(email):
    if not email or "@" not in str(email):
        return False
    domain = str(email).rsplit("@", 1)[1].lower()
    stem = re.sub(r"[^a-z0-9]", "", domain.split(".")[0])
    return any(stem == g or (len(stem) >= 6 and (stem in g or g in stem))
               for g in GC_EMAIL_STEMS)


def is_gc(name):
    """True when this company is Buffalo Construction itself (prefix match, so
    'Buffalo Construction Inc.' and 'Buffalo Construction of Ohio' both hit)."""
    n = normalize_company(name)
    return bool(n) and any(n.startswith(g) for g in GC_NORMALIZED if g)


PREP_TITLE_RE = [re.compile(p, re.I) for p in PREP_TITLE_PATTERNS]
PREP_EXCLUDE_RE = [re.compile(p, re.I) for p in PREP_TITLE_EXCLUDE]


_prep_excluded_titles = {}


def looks_like_prep_meeting(title):
    """Include on "prep", then drop anything naming a different meeting type."""
    t = str(title or "")
    if not any(rx.search(t) for rx in PREP_TITLE_RE):
        return False
    for rx in PREP_EXCLUDE_RE:
        if rx.search(t):
            _prep_excluded_titles[t] = _prep_excluded_titles.get(t, 0) + 1
            return False
    return True


# Every key Procore might put the meeting's date under. The first live run came
# back with meeting_date NULL on all 81 meetings, so "date"/"scheduled_date"/
# "meeting_date" are all absent in this tenant — same class of problem as the
# attendee company. DATE_FIELDS is probed in order and the key that actually
# won is reported by the MEETING DATE diagnostic, so this stops being guesswork.
# CONFIRMED 2026-08: this tenant populates **starts_at** (80 of 81 meetings;
# the 81st fell through to created_at). `date`, `scheduled_date` and
# `meeting_date` — the three the first version probed — are never present, which
# is why every meeting came back dateless. starts_at is listed first now so the
# common case doesn't walk the whole list; created_at stays LAST because it is a
# record-creation timestamp, not when the meeting happened, and is only ever a
# last resort.
DATE_FIELDS = [
    "starts_at", "meeting_date", "date", "scheduled_date", "scheduled_at",
    "datetime", "date_time", "start_date", "start_time", "start_at",
    "occurred_at", "held_at", "actual_start_time", "created_at",
]

_date_fields_used = {}


def meeting_date_of(meeting):
    """The meeting's date, from whichever key this tenant populates."""
    if not isinstance(meeting, dict):
        return None
    for key in DATE_FIELDS:
        v = meeting.get(key)
        if isinstance(v, dict):
            v = pick(v, "date", "value", "start", "start_time")
        if v not in (None, "", [], {}):
            _date_fields_used[key] = _date_fields_used.get(key, 0) + 1
            return v
    _date_fields_used["<none>"] = _date_fields_used.get("<none>", 0) + 1
    return None


def date_like_keys(meeting):
    """Any key on the record whose name or value looks like a date. Used only by
    the diagnostic, so a tenant that puts the date somewhere unexpected reports
    itself instead of needing another round-trip."""
    out = {}
    if not isinstance(meeting, dict):
        return out
    for k, v in meeting.items():
        if isinstance(v, (dict, list)) or v in (None, ""):
            continue
        sv = str(v)
        if re.search(r"(date|time|day|when|start|end)", str(k), re.I) or \
           re.match(r"^\d{4}-\d{2}-\d{2}", sv):
            out[str(k)] = sv[:32]
    return out


# ── Agenda vs Minutes: the reason most Review Queue rows exist ───────────────
# A Procore meeting starts as an AGENDA and is later "converted to minutes".
# **Attendance cannot be recorded until that conversion happens.** So a prep
# meeting still sitting in agenda state has no vendor-side attendee for a
# structural reason, not because anyone forgot — and treating those two the same
# is how a workflow state gets reported as a compliance failure.
#
# Which field carries this is a question about the tenant, not something to
# guess: the same class of unknown as "where is the attendee's company", which
# was solved by probing and reporting rather than by a second guess. The
# candidates are probed in order, every value actually seen is printed by the
# MEETING STATE diagnostic, and anything unrecognised stays "unknown" rather
# than being forced into one bucket.
MEETING_STATE_FIELDS = [
    "status", "meeting_status", "stage", "state", "meeting_stage", "phase",
]
# Keys whose mere presence means the conversion has happened.
MEETING_MINUTES_MARKERS = [
    "minutes_created_at", "converted_to_minutes_at", "minutes_at",
    "minutes_issued_at", "has_minutes", "is_minutes",
]

_meeting_state_paths  = {}   # how each meeting's state was decided
_meeting_state_values = {}   # every raw value seen, per key — the discovery output


def meeting_state(detail):
    """('minutes' | 'agenda' | 'unknown', how_we_decided)."""
    if not isinstance(detail, dict):
        return "unknown", None

    for key in MEETING_MINUTES_MARKERS:
        v = detail.get(key)
        if v in (None, "", False, "false", "False"):
            continue
        _meeting_state_paths[f"marker:{key}"] = _meeting_state_paths.get(f"marker:{key}", 0) + 1
        return "minutes", key

    for key in MEETING_STATE_FIELDS:
        v = detail.get(key)
        if isinstance(v, dict):
            v = pick_name(v)
        if v in (None, ""):
            continue
        sv = str(v)
        _meeting_state_values.setdefault(key, {})
        _meeting_state_values[key][sv] = _meeting_state_values[key].get(sv, 0) + 1
        low = sv.lower()
        if "minute" in low:
            _meeting_state_paths[f"{key}=minutes"] = _meeting_state_paths.get(f"{key}=minutes", 0) + 1
            return "minutes", key
        if "agenda" in low:
            _meeting_state_paths[f"{key}=agenda"] = _meeting_state_paths.get(f"{key}=agenda", 0) + 1
            return "agenda", key

    _meeting_state_paths["unknown"] = _meeting_state_paths.get("unknown", 0) + 1
    return "unknown", None


def template_id_of(meeting):
    for k in TEMPLATE_ID_FIELDS:
        v = meeting.get(k) if isinstance(meeting, dict) else None
        if isinstance(v, dict):
            v = v.get("id")
        if v not in (None, "", []):
            return str(v)
    return None


# ---- Attendee extraction ----------------------------------------------------
# The Procore meetings UI shows one row per attendee with Name, Company, and a
# radio group: Present / Absent / For Distribution Only / Conference. That
# distinction matters here — a vendor listed "For Distribution Only" was sent the
# agenda, they did not sit in the prep meeting — so we keep the raw status and
# let the gold layer decide (see the `requireVendorPresent` setting).

ATTENDANCE_PRESENT_HINTS      = ("present", "attended", "in person", "in_person")
ATTENDANCE_CONFERENCE_HINTS   = ("conference", "phone", "call", "remote", "video")
ATTENDANCE_ABSENT_HINTS       = ("absent", "not attended", "no show")
ATTENDANCE_DISTRIBUTION_HINTS = ("distribution", "for distribution only", "dist only")


def attendance_status(att):
    """Normalize whatever the API gives into
    present | conference | absent | distribution | unknown.

    Handles both the string form (`attendance: "present"`) and the boolean-flag
    form (`attended: true` / `present: true` / `distribution_only: true`)."""
    if not isinstance(att, dict):
        return "unknown"

    raw = pick(att, "attendance", "attendance_status", "status", "attendance_type",
               "presence", "attendee_type")
    if isinstance(raw, dict):
        raw = pick(raw, "name", "value", "label")
    if isinstance(raw, str):
        r = raw.strip().lower()
        for hint in ATTENDANCE_DISTRIBUTION_HINTS:
            if hint in r:
                return "distribution"
        for hint in ATTENDANCE_CONFERENCE_HINTS:
            if hint in r:
                return "conference"
        for hint in ATTENDANCE_ABSENT_HINTS:
            if hint in r:
                return "absent"
        for hint in ATTENDANCE_PRESENT_HINTS:
            if hint in r:
                return "present"

    # Boolean-flag shape.
    if att.get("distribution_only") is True or att.get("for_distribution_only") is True:
        return "distribution"
    if att.get("conference") is True or att.get("via_conference") is True:
        return "conference"
    if att.get("absent") is True:
        return "absent"
    if att.get("attended") is True or att.get("present") is True:
        return "present"
    if att.get("attended") is False or att.get("present") is False:
        return "absent"
    return "unknown"


COMPANY_KEY_RE = re.compile(r"(company|vendor|business|organization|firm)", re.I)


def _deep_company(node, depth=0):
    """Walk the attendee object looking for anything company-shaped, at any
    depth. Returns (name, dotted_path_where_found).

    This exists because the first live run came back with the company missing on
    17 of 17 attendees while attendance status parsed fine — i.e. the data is in
    there, just not under any key that was guessed. Rather than guess again,
    search, and report the path so the shape gets documented instead of
    re-discovered.
    """
    if depth > 4 or not isinstance(node, (dict, list)):
        return None, None
    if isinstance(node, list):
        for item in node:
            n, p = _deep_company(item, depth + 1)
            if n:
                return n, p
        return None, None
    for key, value in node.items():
        if not COMPANY_KEY_RE.search(str(key)):
            continue
        if isinstance(value, str) and value.strip():
            return value, key
        name = pick_name(value)
        if name:
            return name, f"{key}.name"
    for key, value in node.items():
        if isinstance(value, (dict, list)):
            n, p = _deep_company(value, depth + 1)
            if n:
                return n, f"{key}.{p}"
    return None, None


def attendee_company(att):
    """Company name for an attendee, wherever the API decided to put it.

    Tries the documented shapes first (cheap, predictable), then falls back to a
    recursive search. Records which path produced the answer so the run can
    print it — see the ATTENDEE SHAPE diagnostic.
    """
    if not isinstance(att, dict):
        return None
    for key in ("company", "vendor", "business", "organization"):
        n = pick_name(att.get(key))
        if n:
            _company_paths[key] = _company_paths.get(key, 0) + 1
            return n
    direct = pick(att, "company_name", "vendor_name", "business_name", "organization_name")
    if direct:
        _company_paths["<direct>"] = _company_paths.get("<direct>", 0) + 1
        return direct
    for outer in ("login_information", "user", "person", "contact"):
        sub = att.get(outer)
        if isinstance(sub, dict):
            for key in ("company", "vendor", "business"):
                n = pick_name(sub.get(key))
                if n:
                    _company_paths[f"{outer}.{key}"] = _company_paths.get(f"{outer}.{key}", 0) + 1
                    return n
            n = pick(sub, "company_name", "vendor_name")
            if n:
                _company_paths[f"{outer}.company_name"] = _company_paths.get(f"{outer}.company_name", 0) + 1
                return n
    name, path = _deep_company(att)
    if name:
        _company_paths[f"deep:{path}"] = _company_paths.get(f"deep:{path}", 0) + 1
        return name
    # Not on the attendee object. In BCI's tenant that is the normal case — the
    # company is resolved by the directory join afterwards — so this is a
    # neutral observation, not a failure. The real failure counter is
    # "resolved:unresolved".
    _company_paths["on_object:absent"] = _company_paths.get("on_object:absent", 0) + 1
    return None


def commitment_vendor(contract):
    """(name, procore_id, path) for the company a commitment is written against.

    Same failure mode as the attendee company, and so the same treatment. The
    first version of this read only `contract["vendor"]`; Procore's LIST response
    for work_order_contracts is slim and doesn't carry it, so every one of 1500
    ingested contracts produced an empty vendor name and was then silently
    dropped by the silver roster's non-empty filter. The number that reached the
    diagnostic — zero commitment vendors — was read as "BCI has no commitments".

    Documented keys first, then the recursive search, and the caller falls back
    to a per-contract detail call when both come up empty.
    """
    if not isinstance(contract, dict):
        return None, None, None
    for key in ("vendor", "contract_company", "company", "subcontractor", "supplier"):
        value = contract.get(key)
        name = pick_name(value)
        if name:
            vid = value.get("id") if isinstance(value, dict) else None
            _commitment_paths[key] = _commitment_paths.get(key, 0) + 1
            return name, vid, key
        # MEASURED 2026-09: this tenant nests it one level further —
        # vendor.company.name, with `vendor` itself carrying no name at all.
        # 1408 of 1479 contracts resolve here. The recursive search below finds
        # it too, but naming the real shape keeps the common case cheap, keeps
        # the id (which the deep search can't return), and documents what
        # Procore actually sends.
        if isinstance(value, dict):
            inner = value.get("company") or value.get("vendor")
            iname = pick_name(inner)
            if iname:
                vid = (inner.get("id") if isinstance(inner, dict) else None) or value.get("id")
                path = f"{key}.company"
                _commitment_paths[path] = _commitment_paths.get(path, 0) + 1
                return iname, vid, path
    direct = pick(contract, "vendor_name", "contract_company_name", "company_name")
    if direct:
        _commitment_paths["<direct>"] = _commitment_paths.get("<direct>", 0) + 1
        return direct, pick(contract, "vendor_id", "company_id"), "<direct>"
    name, path = _deep_company(contract)
    if name:
        _commitment_paths[f"deep:{path}"] = _commitment_paths.get(f"deep:{path}", 0) + 1
        return name, None, f"deep:{path}"
    _commitment_paths["absent"] = _commitment_paths.get("absent", 0) + 1
    return None, None, None


def fetch_commitment_rows(pid, path, label):
    """List a project's commitments, resolving WHICH request shape carries the
    vendor once per endpoint rather than per project.

    Procore's `view=extended` returns the fat record on most tenants. Whether it
    does here is a question about this tenant, so it gets asked once: on the
    first project that returns any contracts, try extended, and keep it only if
    it actually produced vendors that the default view didn't. Every later
    project reuses that answer — no repeated probing, and no assumption baked in
    from a different tenant's behaviour.
    """
    url = f"{PROCORE_API_BASE_URL}/rest/v1.0/{path}"

    def _list(view):
        params = {"project_id": pid}
        if view:
            params["view"] = view
        return get_paginated(url, params, per_page=VENDOR_PAGE_SIZE, label=label)

    def _vendor_count(rows):
        return sum(1 for r in rows if commitment_vendor(r)[0])

    known = _commitment_view.get(path, "unset")
    if known != "unset":
        return _list(known)

    rows = _list(None)
    if not rows:
        return rows                      # nothing to learn from; ask again next project
    if _vendor_count(rows):
        _commitment_view[path] = None
        return rows
    try:
        extended = _list("extended")
    except Exception:
        extended = []
    if extended and _vendor_count(extended):
        _commitment_view[path] = "extended"
        print(f"  {label}: vendor only present with view=extended — using it from here on.")
        return extended
    _commitment_view[path] = None
    return rows


def detail_worth_trying():
    """Is a per-contract detail call still worth making?

    Yes until the list response has demonstrably carried vendors. After that,
    a contract still missing one is a template or a draft with no vendor on it
    anywhere, and fetching the fat record just spends an API call to confirm
    that. Measured: 72 calls, 0 recoveries.
    """
    if not COMMITMENT_DETAIL_LOOKUP:
        return False
    if _commitment_stats["detail_calls"] >= COMMITMENT_DETAIL_MAX:
        return False
    seen = _commitment_stats["rows"]
    if seen >= COMMITMENT_DETAIL_STANDDOWN_AFTER:
        rate = _commitment_stats["with_vendor"] / seen
        if rate >= COMMITMENT_DETAIL_STANDDOWN_RATE:
            return False
    return True


def attendee_name(att):
    if not isinstance(att, dict):
        return str(att) if att else None
    n = pick(att, "name", "full_name", "display_name")
    if n:
        return n
    for key in ("login_information", "user", "person", "contact"):
        sub = att.get(key)
        if isinstance(sub, dict):
            n = pick(sub, "name", "full_name", "display_name")
            if n:
                return n
            first = pick(sub, "first_name") or ""
            last  = pick(sub, "last_name") or ""
            if first or last:
                return f"{first} {last}".strip()
    first = pick(att, "first_name") or ""
    last  = pick(att, "last_name") or ""
    return f"{first} {last}".strip() or None


def attendee_person_id(att):
    """The Procore user id behind an attendee, which is the join key into the
    project directory people list."""
    if not isinstance(att, dict):
        return None
    for key in ("login_information", "user", "person", "contact"):
        sub = att.get(key)
        if isinstance(sub, dict) and sub.get("id") is not None:
            return str(sub["id"])
    for key in ("user_id", "login_id", "person_id"):
        if att.get(key) is not None:
            return str(att[key])
    return None


def attendee_email(att):
    if not isinstance(att, dict):
        return None
    for key in ("login_information", "user", "person", "contact"):
        sub = att.get(key)
        if isinstance(sub, dict):
            e = pick(sub, "login", "email", "email_address")
            if e and "@" in str(e):
                return str(e)
    e = pick(att, "email", "email_address", "login")
    return str(e) if e and "@" in str(e) else None


def company_from_email(email, vendor_index):
    """Last-resort resolution: match the email's domain against this project's
    vendor names. robertmartinez@jjfloresroofing.co -> "jjfloresroofing", which
    equals normalize_company("JJ Flores Roofing") with spaces removed.

    `vendor_index` maps that space-stripped key -> the vendor's REAL name, and
    the real name is what comes back. Returning the stripped key instead would
    be silently wrong: it re-normalizes to "jjfloresroofing" (no spaces), which
    never equals the roster's "jj flores roofing", so the match would be thrown
    away by the very join it exists to satisfy.

    Only consulted after the directory join fails, and only against vendors
    already on THIS project, so it cannot invent a company out of nothing.
    """
    if not email or "@" not in email or not vendor_index:
        return None
    domain = email.rsplit("@", 1)[1].lower()
    stem = re.sub(r"[^a-z0-9]", "", domain.split(".")[0])
    if len(stem) < 4:
        return None
    for key, real_name in vendor_index.items():
        if key and (key == stem or (len(stem) >= 6 and (stem in key or key in stem))):
            return real_name
    return None


def extract_attendee_list(detail):
    """Every attendee-ish collection on a meeting detail, de-duplicated."""
    if not isinstance(detail, dict):
        return []
    out = []
    for key in ("attendees", "meeting_attendees", "attendance", "invitees",
                "required_attendees", "actual_attendees"):
        v = detail.get(key)
        if isinstance(v, list):
            out.extend([a for a in v if a])
    seen, deduped = set(), []
    for a in out:
        ident = None
        if isinstance(a, dict):
            ident = a.get("id") or (attendee_name(a), attendee_company(a))
        else:
            ident = str(a)
        key = safe_json_dumps(ident)
        if key in seen:
            continue
        seen.add(key)
        deduped.append(a)
    return deduped


# ============================================================
# 5. Project scope
# ============================================================
def fetch_projects_every_status(_get_paginated, endpoint, cid, page_size):
    """The company project list INCLUDING inactive jobs (Oct 2026 fix, copied
    from Safety-Dash main_ingestion.py; this notebook is standalone).

    Procore documents filters[by_status] as "Active" | "Inactive" | "All". This
    cell sent lowercase "all", which Procore ignores and answers with the
    default (active-only) list, so BACKFILL_ALL_HISTORY never saw an inactive
    job. Ask for Active and Inactive separately and merge by id; print both
    counts so a filter Procore ignores can't hide again.
    `_get_paginated(url, params, per_page)` is this cell's pager."""
    by_id, ids_by = {}, {}
    for st in ("Active", "Inactive"):
        try:
            rows = _get_paginated(endpoint, {"company_id": cid, "filters[by_status]": st}, page_size)
        except Exception as e:
            print(f"  filters[by_status]={st} failed: {e}")
            rows = []
        rows = [r for r in (rows or []) if isinstance(r, dict) and r.get("id") is not None]
        ids_by[st] = {r["id"] for r in rows}
        for r in rows:
            by_id.setdefault(r["id"], r)
    n_act, n_inact = len(ids_by["Active"]), len(ids_by["Inactive"])
    print(f"  Project list: {n_act} from by_status=Active, {n_inact} from by_status=Inactive, "
          f"{len(by_id)} unique.")
    if not by_id:
        print("  Neither status filter returned projects; falling back to the default list (active only).")
        rows = _get_paginated(endpoint, {"company_id": cid}, page_size)
        return [r for r in (rows or []) if isinstance(r, dict)]
    if n_inact and ids_by["Inactive"] == ids_by["Active"]:
        print("  WARNING: by_status=Inactive returned the same projects as Active, so Procore is "
              "ignoring the filter. Inactive jobs are NOT in this pull.")
    elif n_inact == 0:
        print("  WARNING: Procore returned 0 inactive projects. Either there are none, or the API "
              "service account can't see them.")
    for pid in ids_by["Inactive"] - ids_by["Active"]:
        if by_id[pid].get("active") is None:
            by_id[pid]["active"] = False
    return list(by_id.values())


def fetch_all_projects():
    """Full project list, Active + Inactive as two requests (see above)."""
    url = f"{PROCORE_API_BASE_URL}/rest/v1.0/projects"
    return fetch_projects_every_status(
        lambda u, params, page_size: get_paginated(u, params, per_page=page_size),
        url, company_id, 300)


def project_dates(p):
    return [str(p.get(k))[:10] for k in
            ("start_date", "actual_start_date", "completion_date",
             "projected_finish_date", "created_at")
            if p.get(k)]


def in_since_window(p):
    ds = project_dates(p)
    return (not ds) or max(ds) >= PROJECTS_SINCE


_excluded_numbers = {}


def project_number_of(p):
    return str(pick(p, "project_number", "number", "job_number") or "").strip()


def is_excluded_project(p):
    """True for a project number the tracker never shows."""
    num = project_number_of(p).upper()
    for pre in EXCLUDED_PROJECT_NUMBER_PREFIXES:
        pre = pre.upper()
        # prefix followed by a separator — "BB-26-050" and "BB 26-050" match,
        # "BBQ-14" does not.
        if num.startswith(pre) and len(num) > len(pre) and not num[len(pre)].isalnum():
            _excluded_numbers[project_number_of(p)] = p.get("name")
            return True
    return False


def looks_completed(p):
    """Projected finish more than COMPLETED_GRACE_DAYS in the past."""
    ends = [str(p.get(k))[:10] for k in ("projected_finish_date", "completion_date") if p.get(k)]
    if not ends:
        return False
    try:
        end = datetime.strptime(max(ends), "%Y-%m-%d").replace(tzinfo=timezone.utc)
    except Exception:
        return False
    return (datetime.now(timezone.utc) - end).days > COMPLETED_GRACE_DAYS


def stage_name(p):
    """The project's stage as plain text. Procore's list response can carry it as
    an object ({"id": ..., "name": "Course of Construction"}); reading str() of
    that dict only worked by accident for substring tests."""
    st = p.get("project_stage") or p.get("stage") or ""
    if isinstance(st, dict):
        st = st.get("name") or st.get("label") or ""
    return str(st).strip()


def is_finished_stage(p):
    """Stage says this job is done, dead or paused. Reads the stage off the LIST
    response — no per-project detail call needed."""
    stage = stage_name(p).lower()
    return any(h in stage for h in FINISHED_STAGE_HINTS)


def is_course_of_construction(p):
    """The tracker's own rule (API activeStageFilter): stage contains
    "construction" and none of NOT_COURSE_OF_CONSTRUCTION."""
    stage = stage_name(p).lower()
    return "construction" in stage and not any(h in stage for h in NOT_COURSE_OF_CONSTRUCTION)


def is_live_project(p):
    """Worth spending API calls on. Procore must still mark it active; then
    either the tracker's course-of-construction rule (SCOPE_MATCHES_TRACKER) or
    the looser not-finished rule."""
    if p.get("active") is False:
        return False
    if str(p.get("status") or "").lower() in ("inactive", "closed", "archived"):
        return False
    if SCOPE_MATCHES_TRACKER:
        return is_course_of_construction(p)
    return not is_finished_stage(p)


print("\nBuilding project scope...")
all_projects = _g.get("all_projects_vendor_cache")
if not all_projects:
    all_projects = fetch_all_projects()

project_names = {p.get("id"): p.get("name") for p in all_projects if p.get("id")}

if INCLUDE_ALL_PROJECTS:
    scope = [p for p in all_projects if in_since_window(p)]
else:
    scope = _g.get("active_projects") or [
        p for p in all_projects
        if p.get("active") is not False
        and str(p.get("status") or "").lower() not in ("inactive", "closed", "archived")]

# Drop the never-real project numbers first, so no later filter has to know
# about them and no API call is ever spent on one.
_before_excl = len(scope)
scope = [p for p in scope if not is_excluded_project(p)]
if _before_excl != len(scope):
    print(f"  excluded {_before_excl - len(scope)} project(s) by number prefix "
          f"{EXCLUDED_PROJECT_NUMBER_PREFIXES}: "
          + ", ".join(sorted(_excluded_numbers)[:8])
          + (" ..." if len(_excluded_numbers) > 8 else ""))

merge_ids = None

# The runtime lever. Narrowing to live jobs only affects what gets FETCHED —
# out-of-scope projects keep their existing rows through the project-level merge
# below, so this is safe to flip in either direction.
if BACKFILL_ALL_HISTORY:
    print(f"  BACKFILL_ALL_HISTORY: pulling every project since {PROJECTS_SINCE}.")
    print("  Expect roughly 5 API calls per project plus one per prep meeting, so a")
    print("  ~250-project tenant is ~20-30 min. Set it back to False afterwards; the")
    print("  nightly active-only run preserves these rows through the project merge.")
    ACTIVE_PROJECTS_ONLY = False

if ACTIVE_PROJECTS_ONLY and not ONLY_PROJECT_IDS:
    before = len(scope)
    _pre_scope = list(scope)
    scope = [p for p in scope if is_live_project(p)]
    merge_ids = [p.get("id") for p in scope]
    print(f"  ACTIVE_PROJECTS_ONLY: {before} -> {len(scope)} projects "
          f"(rule: {'course of construction, same as the tracker' if SCOPE_MATCHES_TRACKER else 'not finished/dead/paused'}; "
          f"{before - len(scope)} skipped, their existing rows are preserved).")
    # Show the stages on each side, so a stage name this rule doesn't expect is
    # visible instead of silently dropping (or keeping) a whole class of jobs.
    _kept, _skipped = {}, {}
    for p in _pre_scope:
        bucket = _kept if is_live_project(p) else _skipped
        k = stage_name(p) or "<no stage>"
        bucket[k] = bucket.get(k, 0) + 1
    print("    fetched: " + ", ".join(f"{k} ({n})" for k, n in sorted(_kept.items(), key=lambda kv: -kv[1])))
    print("    skipped: " + ", ".join(f"{k} ({n})" for k, n in sorted(_skipped.items(), key=lambda kv: -kv[1])[:12]))
    if _pre_scope and not scope:
        raise RuntimeError(
            "Scope filter kept 0 projects. Procore's project list probably isn't "
            "carrying a stage this rule recognises (see 'skipped' above). Refusing "
            "to run an ingest that would fetch nothing; set SCOPE_MATCHES_TRACKER = "
            "False to fall back to the looser rule.")
    print(f"  ~{len(scope) * 4} API calls for rosters + 1 meetings call per project. "
          f"Set ACTIVE_PROJECTS_ONLY = False for a full historical backfill.")

if ONLY_PROJECT_IDS:
    wanted = {str(i) for i in ONLY_PROJECT_IDS}
    scope = [p for p in scope if str(p.get("id")) in wanted]
    merge_ids = [p.get("id") for p in scope]
    print(f"  TARGETED mode: {len(scope)} project(s).")
elif SKIP_COMPLETED_PROJECTS:
    full = list(scope)
    scope = [p for p in scope if not looks_completed(p)]
    merge_ids = [p.get("id") for p in scope]
    print(f"  re-checking {len(scope)}, skipping {len(full) - len(scope)} completed "
          f"(rows preserved via project-level merge).")

if VENDOR_TEST_LIMIT is not None:
    scope = scope[:VENDOR_TEST_LIMIT]
    merge_ids = [p.get("id") for p in scope]
    print(f"  VENDOR_TEST_LIMIT={VENDOR_TEST_LIMIT} — merge mode on so this test "
          f"run can't wipe the other projects.")

print(f"  {len(all_projects)} projects total; {len(scope)} in scope.")


# ---- Roster refresh: which projects get their rosters re-fetched tonight ----
def roster_refresh_tonight(weekday, refresh_weekday=None, backfill=False, only_ids=None):
    """True when EVERY in-scope project's rosters are re-fetched tonight."""
    if refresh_weekday is None or backfill or only_ids:
        return True
    return int(weekday) == int(refresh_weekday)


def roster_fetch_for(pid, refresh_all, known_pids, only_ids=None):
    """Fetch this project's directory vendors + commitments tonight?
    Yes on a refresh night, for a project with no stored directory rows yet
    (new to scope), or when it is explicitly targeted."""
    if refresh_all:
        return True
    if only_ids and str(pid) in {str(i) for i in only_ids}:
        return True
    return str(pid) not in {str(k) for k in known_pids}


_refresh_all = roster_refresh_tonight(datetime.now(timezone.utc).weekday(),
                                      ROSTER_REFRESH_WEEKDAY, BACKFILL_ALL_HISTORY,
                                      ONLY_PROJECT_IDS)

# What bronze already holds, for the nights that reuse it: the project ids with
# directory rows (= "seen before"), each project's stored vendor names (the
# email-domain fallback), and last run's per-project counts/statuses (so the
# scope table can carry them forward instead of reporting zero vendors).
_bronze_directory_pids = set()
_bronze_vendor_norms = {}      # pid(str) -> {spaceless normalized name: vendor_name}
_bronze_scope_rows = {}        # pid(str) -> last run's project_scope row
if spark.catalog.tableExists("bronze_vendor_directory"):
    try:
        for r in spark.table("bronze_vendor_directory").select("project_procore_id", "vendor_name").collect():
            _pid = str(r["project_procore_id"])
            _bronze_directory_pids.add(_pid)
            _vn = r["vendor_name"]
            if _vn:
                _bronze_vendor_norms.setdefault(_pid, {})[normalize_company(_vn).replace(" ", "")] = _vn
    except Exception as e:
        print(f"  could not read bronze_vendor_directory ({e}); treating every project as new.")
if spark.catalog.tableExists("bronze_vendor_project_scope"):
    try:
        for r in spark.table("bronze_vendor_project_scope").collect():
            _bronze_scope_rows[str(r["project_procore_id"])] = r.asDict()
    except Exception as e:
        print(f"  could not read bronze_vendor_project_scope ({e}); counts will not carry forward.")

_roster_pids = [p.get("id") for p in scope
                if roster_fetch_for(p.get("id"), _refresh_all, _bronze_directory_pids, ONLY_PROJECT_IDS)]
if _refresh_all:
    print(f"  Roster refresh night (ROSTER_REFRESH_WEEKDAY={ROSTER_REFRESH_WEEKDAY}): directory "
          f"vendors + commitments re-fetched for all {len(_roster_pids)} in-scope projects.")
else:
    print(f"  Not a roster refresh night (ROSTER_REFRESH_WEEKDAY={ROSTER_REFRESH_WEEKDAY}, "
          f"today={datetime.now(timezone.utc).weekday()}): rosters re-fetched for "
          f"{len(_roster_pids)} project(s) new to scope; the other "
          f"{len(scope) - len(_roster_pids)} keep their stored rows. Project users are fetched "
          f"only where a meeting detail call needs them.")
print(f"  Expected: ~{len(scope)} meetings calls + ~{3 * len(_roster_pids)} roster calls "
      f"+ one users call per project with an uncached prep meeting.")

from pyspark.sql.types import BooleanType as _BoolT
spark.udf.register("is_prep_title", looks_like_prep_meeting, _BoolT())


# ============================================================
# 5b. The meeting-detail carry-forward cache
#
# Reads back what bronze already knows so the run can skip the detail call for
# meetings that cannot have changed. See REUSE_MEETING_DETAILS above for the
# two tests; this is the machinery.
# ============================================================

# write_delta stamps these on every row. They must be stripped before a cached
# row goes back through it, or the second pass would try to add a column that is
# already present.
_BOOKKEEPING_COLS = {"_fabric_loaded_at", "_notebook_run_started_at",
                     "_source_system", "_company_id"}

_detail_cache = {}        # str(meeting_id) -> {"detail": {...}, "attendees": [...]}
_reuse_stats = {"eligible": 0, "reused": 0, "refetched": 0, "no_updated_at": 0,
                "changed": 0, "stale_version": 0, "settled": 0}


def _row_to_dict(row):
    return {k: v for k, v in row.asDict().items() if k not in _BOOKKEEPING_COLS}


def load_meeting_detail_cache(scope_ids):
    """Populate _detail_cache from bronze for the projects we're about to pull.

    Scoped to those projects on purpose: a full-history table is pointless to
    load when the nightly run only touches the live jobs, and the rows for every
    other project are preserved by the merge regardless.
    """
    if not REUSE_MEETING_DETAILS:
        print("  REUSE_MEETING_DETAILS is off — every prep meeting will be re-fetched.")
        return
    if not (spark.catalog.tableExists("bronze_vendor_meeting_details")
            and spark.catalog.tableExists("bronze_vendor_meeting_attendees")):
        print("  No bronze meeting tables yet — first run, nothing to reuse.")
        return

    want = {str(i) for i in scope_ids}
    try:
        details = spark.table("bronze_vendor_meeting_details").collect()
        atts = spark.table("bronze_vendor_meeting_attendees").collect()
    except Exception as e:
        print(f"  could not read the bronze meeting tables ({e}); re-fetching everything.")
        return

    by_meeting = {}
    for a in atts:
        d = _row_to_dict(a)
        mid = str(d.get("meeting_procore_id"))
        by_meeting.setdefault(mid, []).append(d)

    for r in details:
        d = _row_to_dict(r)
        if str(d.get("project_procore_id")) not in want:
            continue
        mid = str(d.get("meeting_procore_id"))
        _detail_cache[mid] = {"detail": d, "attendees": by_meeting.get(mid, [])}

    print(f"  cache: {len(_detail_cache)} prep meeting(s) already in bronze for this scope.")


def _settled(detail_row):
    """True when the meeting is old enough that its record is done changing."""
    if not REUSE_SETTLED_AFTER_DAYS:
        return False
    raw = detail_row.get("meeting_date") or detail_row.get("held_at")
    if not raw:
        return False
    try:
        when = datetime.fromisoformat(str(raw)[:19].replace("Z", ""))
    except Exception:
        return False
    if when.tzinfo is not None:
        when = when.replace(tzinfo=None)
    return (datetime.utcnow() - when).days > REUSE_SETTLED_AFTER_DAYS


def cached_meeting(mid, list_record, pid, pname):
    """The stored (detail_row, attendee_rows) when this meeting is provably
    unchanged, else None — in which case the caller pays for the detail call.

    Returns rows with project_name refreshed (a project can be renamed without
    any of its meetings changing) and the resolution version restamped.
    """
    hit = _detail_cache.get(str(mid))
    if not hit:
        return None
    _reuse_stats["eligible"] += 1
    detail = hit["detail"]

    # A resolution change invalidates every cached row — see the ⚠️ on
    # ATTENDEE_RESOLUTION_VERSION.
    if str(detail.get("_resolution_version")) != str(ATTENDEE_RESOLUTION_VERSION):
        _reuse_stats["stale_version"] += 1
        _reuse_stats["refetched"] += 1
        return None

    stored = detail.get("source_updated_at")
    live = pick(list_record, "updated_at", "updated_on")
    if live and stored:
        if str(live) != str(stored):
            _reuse_stats["changed"] += 1
            _reuse_stats["refetched"] += 1
            return None
    elif _settled(detail):
        _reuse_stats["settled"] += 1          # no updated_at, but long since held
    else:
        _reuse_stats["no_updated_at"] += 1
        _reuse_stats["refetched"] += 1
        return None

    _reuse_stats["reused"] += 1
    d = dict(detail)
    d["project_name"] = pname
    d["project_procore_id"] = pid
    return d, [dict(a) for a in hit["attendees"]]

# ============================================================
# 6. The pull
# ============================================================
meeting_summaries, meeting_details, meeting_attendees, project_users = [], [], [], []
commitments, directory_vendors, sync_errors = [], [], []
project_scope = []
template_id_hits, attendance_shapes, raw_status_values = {}, {}, {}
# Projects whose fetch FAILED, per table. A failed project must keep its stored
# rows (it is dropped from that table's merge list and its partial rows are
# discarded), never be replaced with nothing.
_failed = {"users": set(), "commitments": set(), "directory": set(), "meetings": set()}
_users_fetched_pids = []       # projects whose directory PEOPLE were fetched tonight

load_meeting_detail_cache([p.get("id") for p in scope])
print()

_t0, _n = time.time(), len(scope)

for pi, project in enumerate(scope, start=1):
    pid = project.get("id")
    if pid is None:
        continue
    pname = project.get("name")

    # ---- 6a. Project directory PEOPLE (the attendee -> company bridge) -----
    # A meeting attendee record carries only { id, status, login_information:
    # { id, login, name } } — there is NO company on it. Procore's UI fills that
    # "Company" column by joining the person against the project directory, so
    # the tracker has to do the same. One extra call per project buys the single
    # most important matching signal.
    #
    # Fetched LAZILY (Nov 2026): the map is only consulted when a meeting detail
    # call is made, so `ensure_project_users()` runs just before the first
    # detail call for this project and not at all when every prep meeting is
    # served from the cache. Not fetched = stored rows kept (merge).
    person_company = {}
    project_vendor_norms = {}   # space-stripped key -> the vendor's real name
    _users_done = [False]

    def ensure_project_users(_pid=pid):
        if _users_done[0] or not PULL_PROJECT_USERS:
            return
        _users_done[0] = True
        try:
            rows = get_paginated(f"{PROCORE_API_BASE_URL}/rest/v1.0/projects/{_pid}/users",
                                 {"company_id": company_id}, per_page=VENDOR_PAGE_SIZE,
                                 label="project_users")
            for u in rows:
                if not isinstance(u, dict):
                    continue
                vendor = u.get("vendor")
                cname = pick_name(vendor) or pick(u, "company_name", "company")
                if isinstance(cname, dict):
                    cname = pick_name(cname)
                uid = u.get("id")
                email = pick(u, "email_address", "email", "login")
                if uid is not None and cname:
                    person_company[str(uid)] = cname
                project_users.append({
                    "project_procore_id": _pid,
                    "person_procore_id": uid,
                    "name": pick(u, "name"),
                    "email": email,
                    "company_name": cname,
                    "company_normalized": normalize_company(cname),
                    "is_employee": u.get("is_employee"),
                    "is_gc": is_gc(cname),
                })
            _users_fetched_pids.append(_pid)
        except Exception as e:
            print(f"  project users failed: project={_pid}: {e} (stored rows kept)")
            _failed["users"].add(_pid)
            sync_errors.append({"project_procore_id": _pid, "stage": "project_users",
                                "error": str(e), "created_at": datetime.now(timezone.utc).isoformat()})

    # Rosters tonight, or carried forward from bronze? See ROSTER_REFRESH_WEEKDAY.
    _fetch_roster = pid in _roster_pids

    # ---- 6b. Commitments (work orders + purchase orders) -------------------
    if PULL_COMMITMENTS and _fetch_roster:
        for kind, path in (("work_order", "work_order_contracts"),
                           ("purchase_order", "purchase_order_contracts")):
            try:
                rows = fetch_commitment_rows(pid, path, path)
                for c in rows:
                    vname, vid, _ = commitment_vendor(c)
                    _commitment_stats["rows"] += 1
                    # Last resort: the fat record. Only for contracts the list
                    # view left without a vendor, and hard-bounded — the whole
                    # point of the view probe above is that this stays rare.
                    if (not vname and detail_worth_trying()
                            and isinstance(c, dict) and c.get("id") is not None):
                        _commitment_stats["detail_calls"] += 1
                        try:
                            # request_json returns (payload, status). This used
                            # to assign the tuple to `detail`, so the dict check
                            # below never passed and no detail call could ever
                            # recover a vendor ("72 calls, 0 recoveries").
                            detail, _dstatus = request_json(
                                f"{PROCORE_API_BASE_URL}/rest/v1.0/{path}/{c['id']}",
                                {"project_id": pid})
                            if isinstance(detail, dict):
                                dname, did, _ = commitment_vendor(detail)
                                if dname:
                                    vname, vid = dname, (did or vid)
                                    _commitment_stats["via_detail"] += 1
                                    c = {**c, **detail}
                        except Exception:
                            pass
                    if vname:
                        _commitment_stats["with_vendor"] += 1
                    commitments.append({
                        "project_procore_id": pid,
                        "project_name": pname,
                        "contract_procore_id": c.get("id"),
                        "contract_kind": kind,
                        "contract_number": pick(c, "number", "contract_number"),
                        "contract_title": pick(c, "title", "description"),
                        "contract_status": pick(c, "status"),
                        "vendor_procore_id": vid,
                        "vendor_name": vname,
                        "vendor_normalized": normalize_company(vname),
                        "is_gc": is_gc(vname),
                        "executed": c.get("executed"),
                        "created_at": c.get("created_at"),
                        "raw_json": safe_json_dumps(c),
                    })
            except Exception as e:
                print(f"  {kind} failed: project={pid}: {e} (stored commitment rows kept)")
                _failed["commitments"].add(pid)
                sync_errors.append({"project_procore_id": pid, "stage": kind,
                                    "error": str(e), "created_at": datetime.now(timezone.utc).isoformat()})

    # ---- 6c. Project directory vendors -------------------------------------
    if PULL_DIRECTORY and _fetch_roster:
        try:
            rows = get_paginated(f"{PROCORE_API_BASE_URL}/rest/v1.1/projects/{pid}/vendors",
                                 {"company_id": company_id}, per_page=VENDOR_PAGE_SIZE,
                                 label="project_vendors")
            for v in rows:
                vname = pick(v, "name", "company_name")
                trade = v.get("trade") if isinstance(v, dict) else None
                directory_vendors.append({
                    "project_procore_id": pid,
                    "project_name": pname,
                    "vendor_procore_id": v.get("id"),
                    "vendor_name": vname,
                    "vendor_normalized": normalize_company(vname),
                    "is_gc": is_gc(vname),
                    "trade_name": pick_name(trade),
                    "is_active": v.get("is_active", v.get("active")),
                    "business_type": pick(v, "business_type", "company_type"),
                    "created_at": v.get("created_at"),
                    "raw_json": safe_json_dumps(v),
                })
        except Exception as e:
            print(f"  directory vendors failed: project={pid}: {e} (stored directory rows kept)")
            _failed["directory"].add(pid)
            sync_errors.append({"project_procore_id": pid, "stage": "directory_vendors",
                                "error": str(e), "created_at": datetime.now(timezone.utc).isoformat()})
        # Feed the email-domain fallback: this project's vendor names, normalized
        # with spaces removed, so "JJ Flores Roofing" can be matched against the
        # domain in robertmartinez@jjfloresroofing.co.
        project_vendor_norms = {
            normalize_company(v["vendor_name"]).replace(" ", ""): v["vendor_name"]
            for v in directory_vendors
            if v["project_procore_id"] == pid and v.get("vendor_name")
        }
        project_vendor_norms.pop("", None)
        if pid in _failed["directory"] and not project_vendor_norms:
            project_vendor_norms = dict(_bronze_vendor_norms.get(str(pid), {}))
    elif PULL_DIRECTORY:
        # Not fetched tonight: the stored vendor names feed the email-domain
        # fallback exactly as fresh ones would.
        project_vendor_norms = dict(_bronze_vendor_norms.get(str(pid), {}))

    # ---- 6d. Meetings ------------------------------------------------------
    # LAST on purpose: attendee company resolution needs the project-user and
    # vendor maps built by 6a-6c above.
    if PULL_MEETINGS:
        try:
            meetings = get_paginated(
                f"{PROCORE_API_BASE_URL}/rest/v1.1/projects/{pid}/meetings",
                {"company_id": company_id}, per_page=MEETINGS_PER_PAGE,
                label="meetings")

            # Some tenants nest meetings inside series groups.
            flat = []
            for m in meetings:
                if isinstance(m, dict) and isinstance(m.get("meetings"), list):
                    flat.extend(m["meetings"])
                elif isinstance(m, dict):
                    flat.append(m)

            for m in flat:
                title = pick(m, "title", "name")
                tmpl  = template_id_of(m)
                if tmpl:
                    template_id_hits[tmpl] = template_id_hits.get(tmpl, 0) + 1

                by_title    = looks_like_prep_meeting(title)
                by_template = tmpl == str(PREP_MEETING_TEMPLATE_ID)
                if PREP_MATCH_MODE == "template":
                    is_prep = by_template
                elif PREP_MATCH_MODE == "title":
                    is_prep = by_title
                else:                                   # template_or_title
                    is_prep = by_template or by_title
                if is_prep:
                    which = ("both" if (by_template and by_title)
                             else "template_only" if by_template else "title_only")
                    _prep_source[which] = _prep_source.get(which, 0) + 1

                meeting_summaries.append({
                    "project_procore_id": pid,
                    "project_name": pname,
                    "meeting_procore_id": m.get("id"),
                    "title": title,
                    "series_name": pick(m, "series_name", "meeting_series_name") or pick_name(m.get("series")),
                    "number": pick(m, "number", "meeting_number"),
                    "template_id": tmpl,
                    "is_prep_candidate": is_prep,
                    "raw_json": safe_json_dumps(m),
                })

                if not is_prep:
                    continue

                # Only prep candidates get the (expensive) detail call...
                mid = m.get("id")
                if mid is None:
                    continue

                # ...and not even those, when bronze already holds a row this
                # meeting cannot have changed since. This is the whole nightly
                # saving: after a backfill the back catalogue costs 0 calls.
                hit = cached_meeting(mid, m, pid, pname)
                if hit:
                    _cached_detail, _cached_atts = hit
                    meeting_details.append(_cached_detail)
                    meeting_attendees.extend(_cached_atts)
                    continue

                # The attendee -> company map is only needed from here on.
                ensure_project_users()

                detail, status = request_json(
                    f"{PROCORE_API_BASE_URL}/rest/v1.1/projects/{pid}/meetings/{mid}",
                    {"company_id": company_id})
                if not isinstance(detail, dict):
                    detail = m  # fall back to the list record so the meeting isn't lost

                for _k, _v in date_like_keys(detail).items():
                    _date_key_samples.setdefault(_k, _v)
                d_title = pick(detail, "title", "name") or title
                atts = extract_attendee_list(detail)
                _m_state, _m_state_src = meeting_state(detail)

                meeting_details.append({
                    "project_procore_id": pid,
                    "project_name": pname,
                    "meeting_procore_id": mid,
                    "title": d_title,
                    "series_name": pick(detail, "series_name") or pick_name(detail.get("series")),
                    "number": pick(detail, "number", "meeting_number"),
                    "template_id": template_id_of(detail) or tmpl,
                    "meeting_date": meeting_date_of(detail),
                    "held_at": pick(detail, "held_at", "actual_date", "actual_start_time"),
                    "held": detail.get("held"),
                    "status": pick(detail, "status", "meeting_status"),
                    # Agenda vs minutes — see meeting_state(). Attendance is not
                    # recordable until the meeting is converted to minutes, so
                    # this is what separates "nobody took attendance" from
                    # "nobody could have yet".
                    "meeting_state": _m_state,
                    "meeting_state_source": _m_state_src,
                    "location": pick(detail, "location"),
                    "created_at": detail.get("created_at"),
                    "updated_at": detail.get("updated_at"),
                    "attendee_count": len(atts),
                    "detail_http_status": status,
                    # What the NEXT run compares against. `updated_at` above is
                    # the detail record's; this is the LIST record's, which is
                    # what a later run sees before deciding whether to pay for
                    # the detail call. They are not always the same field value,
                    # so keep both.
                    "source_updated_at": pick(m, "updated_at", "updated_on"),
                    "_resolution_version": ATTENDEE_RESOLUTION_VERSION,
                    "raw_json": safe_json_dumps(detail),
                })

                for a in atts:
                    if isinstance(a, dict):
                        for k in a.keys():
                            _attendee_keys[k] = _attendee_keys.get(k, 0) + 1
                    st = attendance_status(a)
                    attendance_shapes[st] = attendance_shapes.get(st, 0) + 1
                    _raw_st = a.get("status") if isinstance(a, dict) else None
                    if _raw_st is not None:
                        raw_status_values[str(_raw_st)] = raw_status_values.get(str(_raw_st), 0) + 1

                    # Resolution order, best evidence first:
                    #   1. the attendee object itself (some tenants do embed it)
                    #   2. person id -> project directory people  <-- the real one here
                    #   3. email domain -> a vendor already on this project
                    person_id = attendee_person_id(a)
                    email = attendee_email(a)
                    cname = attendee_company(a)
                    csource = "attendee_object" if cname else None
                    if not cname and person_id:
                        cname = person_company.get(person_id)
                        if cname:
                            csource = "directory_join"
                    if not cname:
                        cname = company_from_email(email, project_vendor_norms)
                        if cname:
                            csource = "email_domain"
                    if not cname and email and is_gc_email(email):
                        # A Buffalo employee who isn't in this project's directory.
                        # They are the GC, never the vendor, so resolving them here
                        # keeps them out of the "unresolved" pile where they'd look
                        # like a data problem.
                        cname = GC_COMPANY_NAMES[0].title()
                        csource = "gc_email_domain"
                    if not cname:
                        csource = "unresolved"
                    _company_paths[f"resolved:{csource}"] = _company_paths.get(f"resolved:{csource}", 0) + 1
                    meeting_attendees.append({
                        "project_procore_id": pid,
                        "meeting_procore_id": mid,
                        "attendee_procore_id": a.get("id") if isinstance(a, dict) else None,
                        "attendee_name": attendee_name(a),
                        "attendee_person_id": person_id,
                        "attendee_email": email,
                        "company_name": cname,
                        "company_normalized": normalize_company(cname),
                        "company_source": csource,
                        "is_gc": is_gc(cname),
                        "attendance_status": st,
                        "raw_json": safe_json_dumps(a),
                    })
        except Exception as e:
            print(f"  meetings failed: project={pid}: {e} (stored meeting rows kept)")
            _failed["meetings"].add(pid)
            sync_errors.append({"project_procore_id": pid, "stage": "meetings",
                                "error": str(e), "created_at": datetime.now(timezone.utc).isoformat()})
    # ---- 6e. What did this project actually yield? -------------------------
    # One row per project the run LOOKED AT, whether or not it found anything.
    # This is what lets the dashboard tell "no vendors on this job" apart from
    # "this job was never ingested" — which currently render identically as
    # "No Vendors", i.e. an absence of data displayed as a fact about the job.
    # Counts for a table not fetched tonight (roster skip night, lazy users,
    # or a failed fetch whose stored rows are kept) carry forward from last
    # run's scope row, so a skip night can't report "no vendors".
    _prev = _bronze_scope_rows.get(str(pid), {})

    def _carry(key, fetched_ok, fresh_count):
        if fetched_ok:
            return fresh_count
        v = _prev.get(key)
        try:
            return int(v) if v is not None else fresh_count
        except (TypeError, ValueError):
            return fresh_count

    _dir_ok = _fetch_roster and pid not in _failed["directory"]
    _com_ok = _fetch_roster and pid not in _failed["commitments"]
    _usr_ok = _users_done[0] and pid not in _failed["users"]
    _mtg_ok = pid not in _failed["meetings"]
    project_scope.append({
        "project_procore_id": pid,
        "project_name": pname,
        "project_number": project_number_of(project),
        "directory_vendors": _carry("directory_vendors", _dir_ok,
                                    sum(1 for v in directory_vendors if v["project_procore_id"] == pid)),
        "commitment_vendors": _carry("commitment_vendors", _com_ok,
                                     sum(1 for c in commitments
                                         if c["project_procore_id"] == pid and c.get("vendor_name"))),
        "commitment_rows": _carry("commitment_rows", _com_ok,
                                  sum(1 for c in commitments if c["project_procore_id"] == pid)),
        "project_users": _carry("project_users", _usr_ok,
                                sum(1 for u in project_users if u["project_procore_id"] == pid)),
        "prep_meetings": _carry("prep_meetings", _mtg_ok,
                                sum(1 for m in meeting_details if m["project_procore_id"] == pid)),
        "status_project_vendors": _last_status.get("project_vendors") if _dir_ok else _prev.get("status_project_vendors"),
        "status_work_order": _last_status.get("work_order_contracts") if _com_ok else _prev.get("status_work_order"),
        "status_purchase_order": _last_status.get("purchase_order_contracts") if _com_ok else _prev.get("status_purchase_order"),
        "status_meetings": _last_status.get("meetings"),
        "ingested_at": datetime.now(timezone.utc).isoformat(),
    })

    if pi % 10 == 0 or pi == _n:
        el = time.time() - _t0
        eta = (el / pi) * (_n - pi)
        print(f"  [{pi}/{_n}] {el/60:.1f} min elapsed, ~{eta/60:.1f} min left — "
              f"prep={len(meeting_details)} commitments={len(commitments)} "
              f"directory={len(directory_vendors)} | {_stats['calls']} calls, "
              f"{_stats['sleep']/60:.1f} min in rate-limit pauses "
              f"(budget left: {_stats['remaining']})")

print(f"\nTotals: meetings_seen={len(meeting_summaries)} prep_meetings={len(meeting_details)} "
      f"attendees={len(meeting_attendees)} commitments={len(commitments)} "
      f"directory={len(directory_vendors)} errors={len(sync_errors)}")

_elapsed = time.time() - _t0
print(f"API: {_stats['calls']} calls in {_elapsed/60:.1f} min; "
      f"{_stats['pauses']} rate-limit pauses costing {_stats['sleep']/60:.1f} min "
      f"({100*_stats['sleep']/max(_elapsed,1):.0f}% of the run).")
if _stats["sleep"] > _elapsed * 0.4:
    print("  ⚠️  Most of this run was spent waiting on Procore's rate limit. Either")
    print("      another notebook is pulling from Procore at the same time (check the")
    print("      Procore Nightly / Friday Sweep schedules — they share the same API")
    print("      budget), or the scope is still too wide. ACTIVE_PROJECTS_ONLY = True")
    print("      is the biggest lever; VENDOR_TEST_LIMIT = 20 proves the run works")
    print("      before committing to the full scope.")

# ============================================================
# 7. Bronze writes
# ============================================================
print("\n--- bronze ---")


def _merge_list(base_pids, failed):
    """The projects a table's write replaces: the ones fetched tonight minus
    the ones whose fetch failed (those keep their stored rows). None when the
    run is a plain full overwrite (merge_ids is None) and nothing failed."""
    if base_pids is None:
        if not failed:
            return None
        base_pids = [p.get("id") for p in scope if p.get("id") is not None]
    return [p for p in base_pids if p not in failed]


def _drop_failed(rows, failed):
    """Partial rows collected for a project whose fetch then failed must not
    be written over its stored rows."""
    return [r for r in rows if r.get("project_procore_id") not in failed] if failed else rows


def write_delta_merged(rows, table_name, empty_cols, base_pids, failed):
    """write_delta, but NEVER with empty rows and an empty merge list: that
    combination overwrites the whole table with nothing (a skip night with no
    new projects, or a night where every fetch failed). Skip and say so."""
    ids = _merge_list(base_pids, failed)
    rows = _drop_failed(rows, failed)
    if ids is not None and not ids and not rows:
        print(f"  {table_name}: nothing fetched tonight, stored rows kept as they are.")
        return
    if ids is None and not rows and spark.catalog.tableExists(table_name):
        print(f"  {table_name}: 0 rows fetched on a full-overwrite run; keeping the stored "
              f"table rather than emptying it.")
        return
    write_delta(rows, table_name, empty_cols=empty_cols, merge_project_ids=ids)


# Meetings: every in-scope project was listed tonight (merge_ids), minus the
# ones whose meetings pull failed.
write_delta_merged(meeting_summaries, "bronze_vendor_meeting_summaries",
                   ["project_procore_id", "meeting_procore_id", "title", "is_prep_candidate"],
                   merge_ids, _failed["meetings"])
write_delta_merged(meeting_details, "bronze_vendor_meeting_details",
                   ["project_procore_id", "meeting_procore_id", "title", "meeting_date"],
                   merge_ids, _failed["meetings"])
write_delta_merged(meeting_attendees, "bronze_vendor_meeting_attendees",
                   ["project_procore_id", "meeting_procore_id", "attendee_name",
                    "company_name", "company_normalized", "attendance_status"],
                   merge_ids, _failed["meetings"])
# Rosters: only the projects whose rosters were re-fetched tonight
# (ROSTER_REFRESH_WEEKDAY); everyone else keeps their rows.
write_delta_merged(commitments, "bronze_vendor_commitments",
                   ["project_procore_id", "project_name", "contract_procore_id",
                    "contract_kind", "contract_number", "contract_status",
                    "vendor_procore_id", "vendor_name", "vendor_normalized", "is_gc"],
                   _roster_pids, _failed["commitments"])
# People: only the projects a meeting detail call needed tonight.
write_delta_merged(project_users, "bronze_vendor_project_users",
                   ["project_procore_id", "person_procore_id", "name", "email",
                    "company_name", "company_normalized"],
                   _users_fetched_pids, _failed["users"])
write_delta_merged(directory_vendors, "bronze_vendor_directory",
                   ["project_procore_id", "vendor_procore_id", "vendor_name",
                    "vendor_normalized"],
                   _roster_pids, _failed["directory"])
# Always written. This used to sit inside `if sync_errors:` by mistake, so the
# table only existed after a run where some Procore call failed; the first fully
# clean run then died in the silver build with TABLE_OR_VIEW_NOT_FOUND.
write_delta(project_scope, "bronze_vendor_project_scope",
            empty_cols=["project_procore_id", "project_name", "project_number"],
            merge_project_ids=merge_ids)
write_delta(sync_errors, "bronze_vendor_sync_errors")

# ============================================================
# 8. Silver
# ============================================================
print("\n--- silver ---")

spark.sql("""
CREATE OR REPLACE TABLE silver_vendor_prep_meetings AS
SELECT
    CAST(project_procore_id AS BIGINT)  AS project_procore_id,
    project_name,
    CAST(meeting_procore_id AS BIGINT)  AS meeting_procore_id,
    title,
    series_name,
    CAST(number AS INT)                 AS meeting_number,
    template_id,
    TO_DATE(COALESCE(held_at, meeting_date)) AS meeting_date,
    TO_DATE(meeting_date)               AS scheduled_date,
    TO_DATE(held_at)                    AS held_at,
    CAST(held AS BOOLEAN)               AS held,
    status,
    -- 'agenda' | 'minutes' | 'unknown'. Attendance is only recordable once a
    -- meeting is converted to minutes, so this is what tells a missed step
    -- apart from a step that isn't due yet.
    COALESCE(meeting_state, 'unknown')  AS meeting_state,
    meeting_state_source,
    location,
    CAST(attendee_count AS INT)         AS attendee_count,
    raw_json,
    _fabric_loaded_at
FROM bronze_vendor_meeting_details
WHERE meeting_procore_id IS NOT NULL
  -- The rule is re-applied HERE, not only at fetch time. Bronze is written as a
  -- per-project merge, so tightening what counts as a prep meeting would
  -- otherwise leave every already-ingested pre-contract and kick-off meeting
  -- sitting in the table until that project happened to be re-fetched. A filter
  -- enforced only where data is WRITTEN silently grandfathers whatever was
  -- written under the old rule.
  AND is_prep_title(title)
""")

spark.sql("""
CREATE OR REPLACE TABLE silver_vendor_prep_attendees AS
SELECT
    CAST(project_procore_id AS BIGINT)  AS project_procore_id,
    CAST(meeting_procore_id AS BIGINT)  AS meeting_procore_id,
    CAST(attendee_procore_id AS BIGINT) AS attendee_procore_id,
    attendee_name,
    attendee_person_id,
    attendee_email,
    company_name,
    company_normalized,
    company_source,
    CAST(is_gc AS BOOLEAN)              AS is_gc,
    attendance_status,
    -- "For Distribution Only" means the agenda was sent, not that anyone sat in
    -- the meeting; conference/phone attendance does count as attending.
    CASE WHEN attendance_status IN ('present', 'conference') THEN true ELSE false END AS attended,
    _fabric_loaded_at
FROM bronze_vendor_meeting_attendees
WHERE meeting_procore_id IS NOT NULL
""")

# One row per project the ingest actually looked at. Small, and the only thing
# in the whole pipeline that can distinguish "this job has no vendors" from
# "this job was never pulled".
spark.sql("""
CREATE OR REPLACE TABLE silver_vendor_project_scope AS
SELECT
    CAST(project_procore_id AS BIGINT) AS project_procore_id,
    project_name,
    project_number,
    CAST(directory_vendors  AS INT)    AS directory_vendors,
    CAST(commitment_vendors AS INT)    AS commitment_vendors,
    CAST(commitment_rows    AS INT)    AS commitment_rows,
    CAST(project_users      AS INT)    AS project_users,
    CAST(prep_meetings      AS INT)    AS prep_meetings,
    status_project_vendors,
    status_work_order,
    status_purchase_order,
    status_meetings,
    ingested_at,
    _fabric_loaded_at
FROM bronze_vendor_project_scope
WHERE project_procore_id IS NOT NULL
""")

def _materials_sql(col="contract_number"):
    """Spark SQL predicate: this commitment's number marks it as materials.
    NULL / blank numbers come out FALSE, so an unknown never hides a vendor."""
    v = f"UPPER(LTRIM(COALESCE(CAST({col} AS STRING), '')))"
    tests = [f"{v} LIKE '{p.upper().replace(chr(39), '')}%'"
             for p in MATERIALS_COMMITMENT_PREFIXES if p]
    return " OR ".join(tests) if tests else "FALSE"


# One row per (project, vendor), carrying BOTH provenance flags so the dashboard
# can switch its denominator between commitments and the directory without a
# re-ingest — and show the disagreement between them.
spark.sql("""
CREATE OR REPLACE TABLE silver_vendor_roster AS
WITH commit_all AS (
    SELECT
        *,
        ({materials_sql}) AS is_materials
    FROM bronze_vendor_commitments
    WHERE vendor_normalized IS NOT NULL AND vendor_normalized <> ''
      AND LOWER(COALESCE(is_gc, 'false')) <> 'true'
),
-- Vendors whose only commitments on this project are excluded prefixes (M...
-- materials, P... testing/professional services): not a sub doing work. Removed from the roster on BOTH sides below.
materials_only AS (
    SELECT CAST(project_procore_id AS BIGINT) AS project_procore_id, vendor_normalized
    FROM commit_all
    GROUP BY project_procore_id, vendor_normalized
    HAVING SUM(CASE WHEN is_materials THEN 0 ELSE 1 END) = 0
),
commit_v AS (
    SELECT
        CAST(project_procore_id AS BIGINT) AS project_procore_id,
        project_name,
        vendor_normalized,
        MAX(vendor_name)                       AS vendor_name,
        MAX(CAST(vendor_procore_id AS BIGINT)) AS vendor_procore_id,
        COUNT(*)                               AS contract_count,
        MAX(contract_kind)                     AS contract_kind,
        MAX(contract_status)                   AS contract_status
    FROM commit_all
    WHERE NOT is_materials
    GROUP BY project_procore_id, project_name, vendor_normalized
),
dir_v AS (
    SELECT
        CAST(project_procore_id AS BIGINT) AS project_procore_id,
        project_name,
        vendor_normalized,
        MAX(vendor_name)                       AS vendor_name,
        MAX(CAST(vendor_procore_id AS BIGINT)) AS vendor_procore_id,
        MAX(trade_name)                        AS trade_name
    FROM bronze_vendor_directory
    WHERE vendor_normalized IS NOT NULL AND vendor_normalized <> ''
      AND LOWER(COALESCE(is_gc, 'false')) <> 'true'
    GROUP BY project_procore_id, project_name, vendor_normalized
)
SELECT
    COALESCE(c.project_procore_id, d.project_procore_id) AS project_procore_id,
    COALESCE(c.project_name, d.project_name)             AS project_name,
    COALESCE(c.vendor_normalized, d.vendor_normalized)   AS vendor_normalized,
    COALESCE(c.vendor_name, d.vendor_name)               AS vendor_name,
    COALESCE(c.vendor_procore_id, d.vendor_procore_id)   AS vendor_procore_id,
    d.trade_name,
    (c.vendor_normalized IS NOT NULL) AS from_commitment,
    (d.vendor_normalized IS NOT NULL) AS from_directory,
    COALESCE(c.contract_count, 0)     AS contract_count,
    c.contract_kind,
    c.contract_status,
    current_timestamp()               AS _fabric_loaded_at
FROM commit_v c
FULL OUTER JOIN dir_v d
  ON  c.project_procore_id = d.project_procore_id
  AND c.vendor_normalized  = d.vendor_normalized
LEFT ANTI JOIN materials_only m
  ON  m.project_procore_id = COALESCE(c.project_procore_id, d.project_procore_id)
  AND m.vendor_normalized  = COALESCE(c.vendor_normalized, d.vendor_normalized)
""".replace("{materials_sql}", _materials_sql()))

# ============================================================
# 9. Diagnostics
#
# These answer the questions the ingest itself can't decide:
#   • which vendor roster is actually maintained in this tenant,
#   • whether the meeting record exposes the template id,
#   • whether attendee company names are being returned at all.
# ============================================================
if not RUN_DIAGNOSTICS:
    print("\n(Section 9 diagnostics skipped: RUN_DIAGNOSTICS = False.)")
else:
    print("\n" + "=" * 62)
    print("COVERAGE DIAGNOSTIC — which vendor roster should drive the tracker?")
    print("=" * 62)
    spark.sql("""
    SELECT
        COUNT(DISTINCT CASE WHEN from_commitment THEN project_procore_id END) AS projects_with_commitments,
        COUNT(DISTINCT CASE WHEN from_directory  THEN project_procore_id END) AS projects_with_directory,
        SUM(CASE WHEN from_commitment THEN 1 ELSE 0 END)                      AS vendor_rows_commitment,
        SUM(CASE WHEN from_directory  THEN 1 ELSE 0 END)                      AS vendor_rows_directory,
        SUM(CASE WHEN from_commitment AND from_directory THEN 1 ELSE 0 END)   AS vendor_rows_both,
        SUM(CASE WHEN from_commitment AND NOT from_directory THEN 1 ELSE 0 END) AS commitment_only,
        SUM(CASE WHEN from_directory AND NOT from_commitment THEN 1 ELSE 0 END) AS directory_only
    FROM silver_vendor_roster
    """).show(truncate=False)
    print("Read this as: whichever source covers more PROJECTS is the one BCI keeps")
    print("current. A large `directory_only` count is expected — the project directory")
    print("holds the owner, architect and inspectors, who never need a prep meeting.")
    print("⚠️  A zero in `vendor_rows_commitment` does NOT mean the tenant has no")
    print("    commitments. Read the next block before concluding anything from it.")

    # ---- Did the commitments we fetched survive into the roster? ---------------
    # This block exists because the previous version of this file didn't have it.
    # 1500 contracts were pulled, every one lost its vendor name, the roster's
    # non-empty filter dropped all 1500, and the resulting zero above was written
    # down as "BCI does not use Procore commitments". Bronze count vs silver count,
    # side by side, makes that failure impossible to misread as an absence.
    if PULL_COMMITMENTS:
        print("\n--- COMMITMENT VENDOR RESOLUTION (bronze in -> roster out) ---")
        _cs = _commitment_stats
        print(f"  contracts fetched              : {_cs['rows']}")
        print(f"  ...with a vendor resolved      : {_cs['with_vendor']}")
        print(f"  ...resolved via a detail call  : {_cs['via_detail']} "
              f"({_cs['detail_calls']} detail calls made, cap {COMMITMENT_DETAIL_MAX})")
        if _cs["rows"] and not detail_worth_trying() and _cs["detail_calls"] < COMMITMENT_DETAIL_MAX:
            print("     (detail lookups stood down — the list view is carrying vendors, so the")
            print("      contracts still missing one are templates/drafts that have no vendor)")
        unresolved = _cs["rows"] - _cs["with_vendor"]
        if unresolved:
            print(f"  ...with NO vendor anywhere     : {unresolved}  <-- expected: TEMPLATE / "
                  "PO Template / draft contracts carry none, and drop out of the roster on their own")
        if _commitment_view:
            for path, view in _commitment_view.items():
                print(f"  list view used for {path}: {view or 'default'}")
        if _commitment_paths:
            print("  where the vendor was found:")
            for k, n in sorted(_commitment_paths.items(), key=lambda kv: -kv[1]):
                print(f"    {k}: {n}")
        survived = spark.sql("""
            SELECT COUNT(*) AS n FROM silver_vendor_roster WHERE from_commitment
        """).collect()[0]["n"]
        print(f"  roster rows from commitments   : {survived}")
        if _cs["rows"] and not _cs["with_vendor"]:
            print("  ⚠️  Contracts came back but NONE carried a vendor. That is a SHAPE")
            print("      problem, not an empty tenant. Print one raw_json from")
            print("      bronze_vendor_commitments and tell me which key holds the company:")
            print("        spark.sql('SELECT raw_json FROM bronze_vendor_commitments LIMIT 1')"
                  ".collect()[0][0]")
        elif _cs["with_vendor"] and not survived:
            print("  ⚠️  Vendors resolved but no roster rows — check the is_gc filter; the")
            print("      contracts may all be written against Buffalo Construction itself.")
        if _cs["detail_calls"] >= COMMITMENT_DETAIL_MAX:
            print(f"  ⚠️  Hit the detail-call cap ({COMMITMENT_DETAIL_MAX}); some contracts were")
            print("      left unresolved. Raise COMMITMENT_DETAIL_MAX and re-run.")

    if PULL_COMMITMENTS:
        print("\n--- MATERIALS COMMITMENTS (excluded from the roster) ---")
        print(f"  rule: contract number starts with {list(MATERIALS_COMMITMENT_PREFIXES)}")
        print("  contracts by first character of their number (check the rule fits):")
        spark.sql("""
            SELECT COALESCE(NULLIF(UPPER(SUBSTRING(LTRIM(CAST(contract_number AS STRING)), 1, 1)), ''),
                            '<none>') AS first_char,
                   contract_kind,
                   COUNT(*) AS contracts,
                   MIN(CAST(contract_number AS STRING)) AS example
            FROM bronze_vendor_commitments
            WHERE vendor_normalized IS NOT NULL AND vendor_normalized <> ''
            GROUP BY 1, 2 ORDER BY contracts DESC
        """).show(50, truncate=False)
        _mat = spark.sql(f"""
            WITH c AS (
                SELECT project_procore_id, vendor_normalized,
                       MAX(vendor_name) AS vendor_name,
                       SUM(CASE WHEN {_materials_sql()} THEN 1 ELSE 0 END) AS m,
                       SUM(CASE WHEN {_materials_sql()} THEN 0 ELSE 1 END) AS other
                FROM bronze_vendor_commitments
                WHERE vendor_normalized IS NOT NULL AND vendor_normalized <> ''
                  AND LOWER(COALESCE(is_gc, 'false')) <> 'true'
                GROUP BY project_procore_id, vendor_normalized
            )
            SELECT
                SUM(CASE WHEN m > 0 AND other = 0 THEN 1 ELSE 0 END) AS dropped_supplier_rows,
                SUM(CASE WHEN m > 0 AND other > 0 THEN 1 ELSE 0 END) AS kept_mixed_rows,
                COUNT(DISTINCT CASE WHEN m > 0 AND other = 0 THEN vendor_normalized END)
                                                                     AS dropped_distinct_vendors
            FROM c
        """).collect()[0]
        print(f"  (project, vendor) rows dropped (only M/P contracts): {_mat['dropped_supplier_rows'] or 0}")
        print(f"  ...distinct suppliers                            : {_mat['dropped_distinct_vendors'] or 0}")
        print(f"  kept: also hold an S contract there        : {_mat['kept_mixed_rows'] or 0}")
        print("  Dropped from BOTH rosters, so they leave the `either`/`directory`")
        print("  denominators too. A supplier wrongly dropped: give it a manual vendor entry.")

    print("\n--- MEETING DATE (which key this tenant actually populates) ---")
    for k, n in sorted(_date_fields_used.items(), key=lambda kv: -kv[1]):
        print(f"  {k}: {n}")
    if _date_fields_used.get("<none>"):
        print(f"  ⚠️  {_date_fields_used['<none>']} meeting(s) had NO recognized date key.")
        print("      Date-ish keys actually present on the meeting records:")
        if _date_key_samples:
            for k, v in sorted(_date_key_samples.items()):
                mark = "  <-- add this to DATE_FIELDS" if k not in DATE_FIELDS else ""
                print(f"        {k} = {v}{mark}")
        else:
            print("        (none at all — the meeting record carries no date; the tracker")
            print("         will show meetings without dates, which is cosmetic only)")

    print("\n--- meeting template id exposure ---")
    if template_id_hits:
        for tid, n in sorted(template_id_hits.items(), key=lambda kv: -kv[1])[:15]:
            mark = "  <-- the prep template" if tid == str(PREP_MEETING_TEMPLATE_ID) else ""
            print(f"  template_id={tid}: {n} meetings{mark}")
        print("  => the API exposes the template id. PREP_MATCH_MODE = 'template_or_title'")
        print("     (the default) takes the UNION of the template and the title test, which is")
        print("     what you want. Set it to 'template' only if a title-matched meeting from a")
        print("     different template turns out to be noise.")
    else:
        print("  none of", TEMPLATE_ID_FIELDS, "appeared on any meeting record.")
        print("  => the API does not expose the originating template; the title match is")
        print("     the only available filter. Leave PREP_REQUIRE_TEMPLATE_ID = False.")

    # What the title rule threw away. This is the block to read after tightening it:
    # if a real preparatory meeting is in here, its title needs fixing in Procore or
    # the exclude pattern that caught it needs narrowing.
    # Did the cache actually save anything? A reuse rate of zero means every night
    # is still re-downloading the whole back catalogue — the failure this exists to
    # prevent, and one that is invisible without being counted.
    # ---- Projects the run looked at and found nothing on ------------------------
    # The question this answers: a project shows "No Vendors" in the tracker — did
    # we fetch it and it really has none, or did the fetch come back empty for a
    # reason? A 403 here means the API service account is not on that project's
    # directory, which is common on old jobs and is a PERMISSION story, not a data
    # one. You can see those vendors in Procore because you have access; it doesn't.
    # ---- Agenda vs minutes ------------------------------------------------------
    # THE FIELD NAME IS BEING DISCOVERED HERE, not assumed. If this prints
    # "unknown" for most meetings, MEETING_STATE_FIELDS is looking in the wrong
    # place — the raw values below say where to look instead.
    print("\n--- MEETING STATE (agenda vs minutes) ---")
    _ms_counts = {}
    for _d in meeting_details:
        _k = _d.get("meeting_state") or "unknown"
        _ms_counts[_k] = _ms_counts.get(_k, 0) + 1
    for _k, _n in sorted(_ms_counts.items(), key=lambda kv: -kv[1]):
        print(f"  {_k}: {_n}")
    if _meeting_state_paths:
        print("  decided by:")
        for _k, _n in sorted(_meeting_state_paths.items(), key=lambda kv: -kv[1]):
            print(f"    {_k}: {_n}")
    if _meeting_state_values:
        print("  raw values seen on each candidate key:")
        for _key, _vals in _meeting_state_values.items():
            for _v, _n in sorted(_vals.items(), key=lambda kv: -kv[1])[:8]:
                print(f"    {_key} = {_v!r}: {_n}")
    if _ms_counts.get("unknown"):
        print(f"  ⚠️  {_ms_counts['unknown']} meeting(s) could not be classified. Procore marks a")
        print("      meeting agenda-vs-minutes somewhere this code isn't looking. The raw values")
        print("      above are every candidate key that WAS present — if the distinction is in")
        print("      one of them under a different word, add it to MEETING_STATE_FIELDS. If none")
        print("      of them carry it, print a raw_json from bronze_vendor_meeting_details:")
        print("        spark.sql('SELECT raw_json FROM bronze_vendor_meeting_details LIMIT 1')"
              ".collect()[0][0]")

    # How many Review Queue rows are a workflow state rather than a missed step?
    _agenda_no_vendor = sum(
        1 for _d in meeting_details
        if _d.get("meeting_state") == "agenda"
        and not any(a["meeting_procore_id"] == _d["meeting_procore_id"]
                    and str(a.get("is_gc")).lower() != "true"
                    for a in meeting_attendees))
    if _agenda_no_vendor:
        print(f"  => {_agenda_no_vendor} prep meeting(s) are still AGENDAS with no vendor attendee.")
        print("     Attendance can't be taken until they're converted to minutes, so those are")
        print("     waiting on the super, not evidence the meeting was run badly. The tracker")
        print("     shows them separately from meetings that WERE converted and still have no")
        print("     attendance — only the second group is a missed step.")

    print("\n--- PROJECTS WITH NO VENDORS (and the HTTP status that produced it) ---")
    _empty = [r for r in project_scope
              if not r["directory_vendors"] and not r["commitment_vendors"]]
    if not _empty:
        print(f"  none — all {len(project_scope)} project(s) in scope yielded at least one vendor.")
    else:
        print(f"  {len(_empty)} of {len(project_scope)} project(s) in scope came back with no vendors.")
        _by_status = {}
        for r in _empty:
            k = (r["status_project_vendors"], r["status_work_order"], r["status_purchase_order"])
            _by_status.setdefault(k, []).append(r)
        for (sv, wo, po), rows in sorted(_by_status.items(), key=lambda kv: -len(kv[1])):
            print(f"  vendors HTTP {sv} / work_order {wo} / purchase_order {po}: {len(rows)} project(s)")
            for r in rows[:5]:
                print(f"      {r['project_number'] or '(no number)':<14} {str(r['project_name'])[:44]}")
            if len(rows) > 5:
                print(f"      ... and {len(rows) - 5} more")
            if 403 in (sv, wo, po) or 404 in (sv, wo, po):
                print("      ^ 403/404 = the API service account has no access to that project's")
                print("        tool. NOT an empty roster. Grant it access in Procore (the same")
                print("        fix as the safety dashboard's private Observations) and re-run.")
            elif (sv, wo, po) == (200, 200, 200):
                print("      ^ all 200 with zero rows: Procore says these jobs genuinely have no")
                print("        vendors on the directory AND no commitments written. If you can see")
                print("        vendors on one of these in Procore, send me its project number —")
                print("        that would mean the account sees a different view than you do.")

    print("\n--- DETAIL-CALL REUSE (what this run did NOT have to fetch) ---")
    _rs = _reuse_stats
    if not REUSE_MEETING_DETAILS:
        print("  disabled (REUSE_MEETING_DETAILS = False) — full sweep, everything re-fetched.")
    else:
        print(f"  prep meetings already in bronze : {_rs['eligible']}")
        print(f"  reused, no API call             : {_rs['reused']}"
              + (f"  ({_rs['settled']} on the age rule, no updated_at)" if _rs["settled"] else ""))
        print(f"  re-fetched                      : {_rs['refetched']}")
        if _rs["changed"]:
            print(f"    - {_rs['changed']} genuinely changed since last run")
        if _rs["stale_version"]:
            print(f"    - {_rs['stale_version']} built by an older resolution version "
                  f"(now {ATTENDEE_RESOLUTION_VERSION}) — expected once after a logic change")
        if _rs["no_updated_at"]:
            print(f"    - {_rs['no_updated_at']} re-read ONLY because the list record carries no")
            print(f"      updated_at and the meeting is within REUSE_SETTLED_AFTER_DAYS "
                  f"({REUSE_SETTLED_AFTER_DAYS}). If this number is above 0 every night,")
            print("      lower REUSE_SETTLED_AFTER_DAYS or confirm the list carries updated_at.")
        if _rs["eligible"] and not _rs["reused"]:
            print("  ⚠️  NOTHING was reused despite bronze having rows. Every night is paying")
            print("      for the whole back catalogue. Check that the list record carries")
            print("      updated_at, or lower REUSE_SETTLED_AFTER_DAYS.")
        elif _rs["reused"]:
            print(f"  => {_rs['reused']} detail call(s) saved on this run.")

    print("\n--- PREP TITLE EXCLUSIONS (said 'prep' but named another meeting type) ---")
    if _prep_excluded_titles:
        for t, n in sorted(_prep_excluded_titles.items(), key=lambda kv: -kv[1])[:25]:
            print(f"  {n:>3}x  {t}")
        print(f"  => {sum(_prep_excluded_titles.values())} meeting(s) dropped. Check none of these is")
        print("     a genuine preparatory meeting before trusting the numbers above.")
    else:
        print("  none — no title matched both an include and an exclude pattern.")

    # The template id is reported, not used. Kept because a big gap between the two
    # is exactly what revealed that the template does not mean "preparatory".
    print("\n--- template id vs the title rule (informational) ---")
    _tmpl_n = template_id_hits.get(str(PREP_MEETING_TEMPLATE_ID), 0)
    print(f"  meetings on template {PREP_MEETING_TEMPLATE_ID}: {_tmpl_n}")
    print(f"  meetings the TITLE rule accepted    : {len(meeting_details)}")
    if _tmpl_n > len(meeting_details):
        print(f"  => {_tmpl_n - len(meeting_details)} meeting(s) were built from the prep template but are")
        print("     NOT preparatory meetings by title — pre-contract, kick-off, coordination.")
        print("     That gap is why PREP_MATCH_MODE is 'title'; do not 'improve' it back to a union.")

    print("\n--- how each prep meeting was identified ---")
    for k in ("both", "template_only", "title_only"):
        if k in _prep_source:
            print(f"  {k}: {_prep_source[k]}")
    if _prep_source.get("template_only"):
        print(f"  => {_prep_source['template_only']} meeting(s) came from the prep template but")
        print("     do NOT have 'prep' in the title. The title heuristic alone would have")
        print("     missed them — this is why PREP_MATCH_MODE defaults to the union.")
    if _prep_source.get("title_only"):
        print(f"  => {_prep_source['title_only']} meeting(s) are titled like prep meetings but were")
        print("     built from a different template. Worth a look: either they belong and the")
        print("     union is doing its job, or someone free-typed a meeting that isn't one.")

    print("\n--- endpoint reachability (tells 'no data' apart from 'no permission') ---")
    for (label, status), n in sorted(_endpoint_status.items()):
        note = ""
        if status in (403, 404):
            note = ("  <-- NOT a 'no rows' answer: the tool is disabled for this project or the "
                    "API user lacks permission on it")
        print(f"  {label:<28} HTTP {status}: {n} project(s){note}")
    if any(s in (403, 404) for (lbl, s) in _endpoint_status
           if lbl in ("work_order_contracts", "purchase_order_contracts")):
        print("  ⚠️  Commitments returned 403/404 on some projects. A zero commitment count in")
        print("      the COVERAGE DIAGNOSTIC above may therefore mean 'no access', not 'no")
        print("      contracts' — grant the API service account read on Commitments before")
        print("      concluding BCI doesn't use them.")

    if _withheld:
        print("\n  ⚠️  ROWS WITHHELD — Procore's Total header exceeded the rows actually returned:")
        for lbl, n in sorted(_withheld.items(), key=lambda kv: -kv[1]):
            print(f"        {lbl}: on {n} project(s)")
        print("      The data EXISTS and this service account cannot see all of it. That is a tool")
        print("      permission in Procore, not an empty dataset. Same failure mode that hid private")
        print("      Observations from the safety dashboard. Run fabric/diagnose_commitments.py.")

    print("\n--- ATTENDEE SHAPE (where the company name actually lives) ---")
    print("  top-level keys seen on attendee objects:")
    for k, n in sorted(_attendee_keys.items(), key=lambda kv: -kv[1])[:30]:
        print(f"    {k}: {n}")
    print("  path that produced the company name:")
    for k, n in sorted(_company_paths.items(), key=lambda kv: -kv[1]):
        print(f"    {k}: {n}")
    _unresolved = _company_paths.get("resolved:unresolved", 0)
    _resolved   = sum(v for k, v in _company_paths.items() if k.startswith("resolved:")) - _unresolved
    print(f"  => {_resolved} attendee(s) resolved, {_unresolved} unresolved.")
    if _company_paths.get("resolved:email_domain"):
        print(f"  note: {_company_paths['resolved:email_domain']} resolved by EMAIL DOMAIN rather than")
        print("        the directory join — those people aren't in the project directory. Worth a")
        print("        spot-check, and worth adding them to the Procore project directory.")
    if _unresolved:
        print(f"  ⚠️  {_unresolved} attendee(s) could not be tied to a company by any route: not on")
        print("      the record, not in the project directory, and the email domain matched no")
        print("      vendor on the job. Those meetings can still match on the title. Sample:")
        try:
            _sample = spark.sql("""
                SELECT raw_json FROM bronze_vendor_meeting_attendees
                WHERE raw_json IS NOT NULL LIMIT 1""").collect()
            if _sample:
                print("\n  SAMPLE ATTENDEE RECORD (copy this back):")
                print("  " + str(_sample[0]["raw_json"])[:1500])
        except Exception as _e:
            print(f"  (couldn't read a sample row: {_e})")

    print("\n--- attendance status shapes seen ---")
    print("  raw `status` values returned by Procore:")
    for v, n in sorted(raw_status_values.items(), key=lambda kv: -kv[1]):
        known = attendance_status({"status": v})
        mark = "" if known != "unknown" else "   <-- NOT recognized; add a hint for it"
        print(f"    {v!r} -> {known}{mark}")
    for st, n in sorted(attendance_shapes.items(), key=lambda kv: -kv[1]):
        print(f"  {st}: {n}")
    _unknown = attendance_shapes.get("unknown", 0)
    if _unknown:
        print(f"  ({_unknown} attendee(s) carried NO status field at all — nobody ticked a box for")
        print("   them. That is different from an unrecognized value; every status string Procore")
        print("   actually returned is listed above and is understood.)")
    if _unknown > sum(attendance_shapes.values()) * 0.5:
        print("  ⚠️  Most attendees came back 'unknown' — the attendance field is in a")
        print("     shape attendance_status() doesn't recognize. Inspect a raw_json row")
        print("     in bronze_vendor_meeting_attendees and extend the hint lists.")

    print("\n--- attendee company coverage (the primary matching signal) ---")
    spark.sql("""
    SELECT
        COUNT(*)                                                          AS attendee_rows,
        SUM(CASE WHEN company_normalized IS NULL OR company_normalized = ''
                 THEN 1 ELSE 0 END)                                       AS missing_company,
        SUM(CASE WHEN is_gc THEN 1 ELSE 0 END)                            AS buffalo_attendees,
        SUM(CASE WHEN NOT is_gc AND company_normalized <> '' THEN 1 ELSE 0 END) AS vendor_attendees
    FROM silver_vendor_prep_attendees
    """).show(truncate=False)
    print("If `missing_company` is high, attendee_company() is looking in the wrong")
    print("place — inspect raw_json and extend it. Title matching still works, but at")
    print("lower confidence.")

    print("\n--- prep meetings per project (top 15) ---")
    spark.sql("""
    SELECT project_procore_id, MAX(project_name) AS project_name, COUNT(*) AS prep_meetings
    FROM silver_vendor_prep_meetings
    GROUP BY project_procore_id
    ORDER BY prep_meetings DESC
    """).show(15, truncate=False)

print("\nVendor compliance ingestion complete. Next: build_vendor_gold.py")
