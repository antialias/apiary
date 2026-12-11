"""The Google Gemini API driver (shared): an `api` account the brain never
polls for balance; its key is dispensed to the proxy for Gemini chat models
(and Nano Banana 2.1 images in the household edition)."""
import json
import os
import urllib.request

import claude_usage_exporter as core
from providers import keyring


# Google's Gemini API (Gemini 4 chat models, plus Nano Banana 2.1 images in the
# household edition): an `api` account the brain polls nothing from. Each
# account is a named key on the keyring (enabled while the tenant's keys file
# holds one), pasted on the auth surface. Google publishes no balance or credit
# read for an API key, so the reading is built here with nothing read; the key
# is dispensed to the proxy, and contacted only by enrolment's probe.
GOOGLE_CREDS_FILE = "google.json"  # in each tenant's dir
# Enrolment's probe: GET /v1beta/models, free, and refused (400 API_KEY_INVALID)
# for a key Google does not know.
GOOGLE_MODELS_URL = os.environ.get("GOOGLE_MODELS_URL",
                                   "https://generativelanguage.googleapis.com/v1beta/models")


# ---- Google Gemini API ---------------------------------------------------------
#
# Google bills in dollars, from a Prepay credit balance (or bundled monthly
# Google Developer Program credits on AI Pro / Ultra) or monthly in arrears
# (Postpay), and gives an API key no read of either. So nothing is polled. The
# reading is the account's shape with every amount unknown: one money pot,
# `balance`, in dollars, its balance null. The dial check then reads `paid`
# with basis unknown wherever the route may pay (§1.6 api walk: an unknown
# limit does not block), and the owner's budget on <account>/balance, counted
# from the proxy's entries, is the one cap here. A Prepay balance at $0 is
# Google's 402, which the proxy reports as the pot shut (unpaid).

GOOGLE_POT = "balance"


def _google_reading(as_of):
    """The §1.5 reading of an account nothing can be read from: an api
    account, one money pot in dollars whose balance is unknown (None, never
    0), its open and entitlement unknown too."""
    limits = [{"id": "balance", "kind": "balance", "amount": None, "unit": "usd",
               "unit_usd": 1.0, "basis": "unknown", "as_of": as_of}]
    pot = {"id": GOOGLE_POT, "type": "money", "draw": 1, "unit": "usd",
           "unit_usd": 1.0, "entitlement": {"state": "unknown", "basis": "unknown"},
           "open": None, "open_basis": None, "limits": limits}
    return {"provider": "google", "kind": "api", "as_of": as_of,
            "source": "none: Google publishes no balance read for an API key", "ok": True,
            "plan": {"label": None, "basis": "unknown"},
            "pots": [pot], "beside": [], "models": {}}


def _get_google_models(key):
    req = urllib.request.Request(GOOGLE_MODELS_URL, headers={
        "x-goog-api-key": key, "Accept": "application/json"})
    with core.key_urlopen(req, timeout=15) as resp:
        return json.loads(resp.read().decode("utf-8"))


def _google_probe(key):
    """Enrolment's probe: the model list answers 200 only to a key Google
    knows. It reads no balance (there is none to read)."""
    _get_google_models(key)
    return None


# Named accounts on the keyring (providers/keyring.py), their keys in
# GOOGLE_CREDS_FILE, pasted on the auth surface (probed with the free model
# list before it is saved). Each chat or image charge is in dollars, worked out
# by the proxy from the answer's usageMetadata at Google's published rates, so
# the unit needs no rate table (one on `usd` would also be OpenAI's).
KEYS = keyring.register(
    "google", "Google Gemini API", GOOGLE_CREDS_FILE,
    # Nothing is fetched (no balance read): the reading is built once the
    # account holds a key.
    lambda _key: None, lambda _raw, as_of: (_google_reading(as_of), ""), _google_probe,
    "Name the account (google, say) and paste a Gemini API key (Google AI Studio, "
    "Get API key) from a project with billing set up. It is validated with a free model list "
    "before anything is saved; a name already enrolled has its key replaced.",
    "Static API keys, held by this brain alone: the routing proxy is dispensed each one "
    "by GET /api-key.",
    what="models",
    api_pot=GOOGLE_POT,
    ledger={"unit": "usd", "tables": ()},
    # Non-chat Google model: Nano Banana 2.1 serves image requests (household
    # image door). Every other Google model defaults to chat.
    modality={"gemini-nano-banana-2.1": "image"},
    # The prepaid notices (notices.py): AI Studio's billing page, where Prepay
    # credits are bought.
    name="Google", serves="Gemini chat models and Nano Banana 2.1 images",
    billing="https://aistudio.google.com/billing")
