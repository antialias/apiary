"""The brain's driver registry: what each provider module adds to the core.

The core (claude_usage_exporter.py) knows providers only through the tables
below. A driver module imports the core, defines its poller and authority, and
calls register() once at import; an entry point (brain.py, brain_household.py)
imports the drivers it ships, so the set of providers is the set of imports.
The tables are filled in import order, and that order is the one every payload
lists providers in.

register(pid, spec) takes the PROVIDERS row and these keys beside it:
    api_pot   the money pot of an api-kind provider's account (§1.2): marks the
              provider api, which /api-key dispenses and the dial check walks
    ledger    {"unit", "tables", "rates"}: the provider's pots are countable
              in that unit (§1.7), whose charges need those rate tables;
              rates, when given, are published as ledger.rates[unit]
    modality  {model: "image"}: what a model of this provider makes, when it
              is not chat (_model_modality)
Row keys for a provider whose accounts and models are the tenant's to learn
at run time, not a fixed table (each optional; the core consults them):
    account_kind  the kind of every account of the provider, in place of the
              subscription | api the core derives (§1.2). A kind of the
              driver's own comes with the three keys below
    money_pot the name of the money pot of the provider's accounts, or None:
              they have none (an allowance only), so nothing pays for one,
              no pot of it is listed or taken in a class's pay, and no owner
              action is offered for it
    dial_check(standing) -> check: the dial check of an account of the
              driver's own kind, from its standing alone, in place of the
              core's walk of windows and pots (dial_check); the standing has
              as_of
    standing_keys  the keys of its reading carried whole into the account's
              standing, its own facts as it rendered them
    report_kinds  the kinds of report only this provider's accounts take,
              each handed to report(); a report of one is a counted event
              (boot and seq), never a reading
    route_accounts(t, cls, member, roster_accounts) -> [account]: the
              accounts that back one class member's route, in rank order, in
              place of every roster account of the provider (_routes);
              roster_accounts is that set, sorted
    modality_of(t, model) -> "chat" | "image" | None: what a model makes, as
              tenant t can see it; None is unknown, which a class may name
              (only a known modality that contradicts the class is refused)
    catalog(t) -> [{"model", ...}]: the models tenant t may add to a ladder,
              each in the catalogue's shape (_catalog), in place of the ones
              the LAN tenant's classes name
    report(t, ev, account, provider, reporter) -> (result, why): the handler
              of a report of one of its report_kinds, after the core's checks
              of id, account and read_at
    retire(t): what the provider drops of a tenant retired (DELETE /tenants)
    poll_interval  seconds between polls of each of its targets, in place of
              POLL_INTERVAL
Row keys the prepaid notices read (notices.py), each optional (null when
absent), declared by the driver: name (the provider's name in words, "Acme"),
serves (what stops when its money runs out, "image generation"), billing
(the page where the owner pays, a URL).
Row keys the core reads, each callable taking the tenant first (tenancy.Tenant:
a driver keeps that tenant's credentials and watchers in
tenant.store_for(pid, make), never at module level): poll(t, prev, account=),
enabled(t), accounts(t), auth {kind, label, custody, enroll, status(t, now),
begin(t, account=), complete(t, grant, fields), remove(t, account)},
api_key(t, account), lanes
(its accounts serve the lanes, as the account loop's do), account_loop
{start(t), load(t), names(t), poll(t, name, meta), generation(t, name),
expires_at(t, name)} (the one provider whose accounts the account loop polls),
sizing(wid, kind) (pure: no tenant).

register_class_key(key, kind, default) adds a key a class document may carry
beside the core's: of Python type kind (bool, int, str), default when absent.
A strict PUT checks its type, every published class and route carries it, and
a starter never copies it (it is each member's own choice). A driver reads it
from the class it is handed (route_accounts).
register_route(method, path, handler, root=False) adds an HTTP route the
core's dispatch does not know, for GET, POST, PUT, PATCH or DELETE, served
under /t/<tenant>/<path>: handler(tenant, request_handler, parsed_url)
answers it. root=True serves it at /<path>, outside every tenant (the
operator's): handler(request_handler, parsed_url). One segment of the path
may be a variable, "<name>" (/things/<thing_id>): it matches any one non-empty
segment, and the handler takes it as the keyword argument `name`. An exact
path wins over a pattern.

EVENT_ROW_ANNOTATORS: callables annotate(tenant, account, event, row,
standings) -> dict or None. A driver may add keys to an event's published row
(fleet.<row>.events[]): the core adds the dict's keys to each row as it builds
it, from the standing's event, the row so far and every account's standing.

FORECAST_RESULT_HOOKS: callables hook(tenant, result), called by the forecast
worker on each new result before it stores it (t.forecast), so no render reads
a result a hook has not seen. A hook may add keys to a row of the result
(result["rows"][row]). A hook that raises is logged and the result is stored
as it stands.

ROW_ANNOTATORS: callables annotate(tenant, row, doc, standings) -> dict or
None, called for each row of the published fleet (row "proxy" or a selection
key; doc that row's published dict, its burn, forecast and events in place)
as the forecast is attached: the core adds the dict's keys to the row. One
that raises is logged, adds nothing to that row, and the render stands.
"""

PROVIDERS = {}
_API_POTS = {}
_COUNTABLE_UNITS = {}
_LEDGER_RATES = {}
_LEDGER_RATE_TABLES = {}
_MODEL_MODALITY = {}
OWN_KINDS = {}  # a driver's own account kind -> its row
REPORT_KINDS = {}  # a driver's own report kind -> its provider id
CLASS_FIELDS = {}  # a driver's class key -> (type, default)
ROUTES = {}
ROOT_ROUTES = {}
EVENT_ROW_ANNOTATORS = []
FORECAST_RESULT_HOOKS = []
ROW_ANNOTATORS = []


def register(pid, spec):
    """Add provider `pid`. A second registration of one id is a wiring fault."""
    if pid in PROVIDERS:
        raise ValueError(f"provider {pid!r} is registered twice")
    row = dict(spec)
    pot = row.pop("api_pot", None)
    ledger = row.pop("ledger", None)
    modality = row.pop("modality", None)
    if pot:
        _API_POTS[pid] = pot
    if ledger:
        unit = ledger["unit"]
        _COUNTABLE_UNITS[pid] = unit
        _LEDGER_RATE_TABLES[unit] = tuple(ledger.get("tables") or ())
        if ledger.get("rates"):
            _LEDGER_RATES[unit] = ledger["rates"]
    for model, kind in (modality or {}).items():
        _MODEL_MODALITY[(pid, model)] = kind
    if row.get("account_kind") in OWN_KINDS:
        raise ValueError(f"account kind {row['account_kind']!r} is declared twice")
    if row.get("account_kind") and (row.get("dial_check") or "money_pot" in row):
        OWN_KINDS[row["account_kind"]] = row
    for kind in row.get("report_kinds") or ():
        if kind in REPORT_KINDS:
            raise ValueError(f"report kind {kind!r} is declared twice")
        REPORT_KINDS[kind] = pid
    PROVIDERS[pid] = row
    return row


def register_class_key(key, kind, default):
    """A class key of a driver's own (see above). Twice is a wiring fault."""
    if key in CLASS_FIELDS:
        raise ValueError(f"class key {key!r} is registered twice")
    CLASS_FIELDS[key] = (kind, default)


def register_route(method, path, handler, root=False):
    """Serve `method /t/<tenant>path` with handler(tenant, request_handler,
    parsed_url), or `method path` with handler(request_handler, parsed_url)
    when root."""
    table = ROOT_ROUTES if root else ROUTES
    key = (method.upper(), path.rstrip("/"))
    if key in table:
        raise ValueError(f"route {key} is registered twice")
    if sum(1 for seg in key[1].split("/") if seg.startswith("<")) > 1:
        raise ValueError(f"route {key}: one variable segment at most")
    table[key] = handler


def find_route(table, method, path):
    """(handler, {variable: segment}) for `method path` in a route table, or
    (None, None). An exact path first, then a path with a variable segment."""
    handler = table.get((method, path))
    if handler is not None:
        return handler, {}
    segs = path.split("/")
    for (m, pattern), handler in table.items():
        if m != method or "<" not in pattern:
            continue
        pats = pattern.split("/")
        if len(pats) != len(segs):
            continue
        params = {}
        for want, got in zip(pats, segs):
            if want.startswith("<") and want.endswith(">"):
                if not got:
                    break
                params[want[1:-1]] = got
            elif want != got:
                break
        else:
            return handler, params
    return None, None
