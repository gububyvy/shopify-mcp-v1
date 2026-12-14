"""Probes: a product held as draft in EcomTakeover is never made live through this server (owner 13-12-2026).

The app keeps the holds (product_draft_holds); this server reads them from
GET {ETO_APP_URL}/api/products/draft-holds/by-shop?shop=<shop> with the read key ETO_AGENT_KEY. Rules under test:

- a write that makes a held product live (status active/unlisted, published, published_at, a channel publish, a
  schedule, productSet/productUpdate/productChangeStatus ACTIVE, publicationUpdate add, productDuplicate active) is
  refused and NOTHING of it is sent to Shopify;
- a product that is not held goes through;
- ETO_AGENT_KEY not set: the check is inactive, nothing is refused, a warning is logged at start and per live write;
- the key set but the hold list cannot be read (timeout, app down, 401, 403, 500, shop not found, incomplete, malformed,
  another shop): only live-making writes are refused; title, tags, draft, archive keep working and never ask the app;
- a live write that does not name its product by id (productSet by handle, a bulk operation) is refused when the shop
  has any hold or the list cannot be read; a new product (create) is allowed;
- bulk tools judge per product: the held ones are refused and listed in held_as_draft, the others go ahead;
- the list is cached at most HOLD_CACHE_SECONDS; a failed read is never cached as a pass;
- the key is sent as X-Agent-Key and never appears in an answer.

Run: python tests_draft_hold_guard.py   (no network: Shopify and the app are faked at the httpx transport)
"""
import asyncio
import logging
import json
import os
import sys

import httpx

os.environ["SHOPIFY_STORE"] = "teststore"
os.environ["SHOPIFY_ACCESS_TOKEN"] = "shpat_test_only"
os.environ["ETO_APP_URL"] = "https://app.test"
KEY = "eto_read_key_for_tests_only_123"
os.environ["ETO_AGENT_KEY"] = KEY
os.environ.pop("ETO_DRAFT_HOLD_CHECK", None)
os.environ.pop("SHOPIFY_CLIENT_ID", None)
os.environ.pop("SHOPIFY_CLIENT_SECRET", None)
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import server  # noqa: E402

server.READ_BACK_RETRY_DELAY = 0
fouten = []


class _Grab(logging.Handler):
    def __init__(self):
        super().__init__()
        self.lines = []

    def emit(self, rec):
        self.lines.append(rec.getMessage())


GRAB = _Grab()
server.logger.addHandler(GRAB)


def check(naam, ok, extra=""):
    print(("  OK   " if ok else "  FOUT ") + naam + (f"  [{extra}]" if (extra and not ok) else ""))
    if not ok:
        fouten.append(naam)


HELD, FREE, FREE2 = 101, 202, 303


class World:
    """Shopify (REST + GraphQL) and the EcomTakeover app, at the httpx transport."""

    def __init__(self):
        self.app_mode = "ok"        # ok | timeout | connect | status:<n> | notjson | notfound | incomplete | malformed | othershop
        self.held = [str(HELD)]
        self.app_calls = []
        self.writes = []            # (kind, detail) of every Shopify write sent
        self.products = {pid: {"status": "draft", "title": f"P{pid}", "tags": ""} for pid in (HELD, FREE, FREE2)}

    def handler(self, request: httpx.Request) -> httpx.Response:
        if request.url.host == "app.test":
            self.app_calls.append({"path": request.url.path, "shop": request.url.params.get("shop"),
                                   "key": request.headers.get("x-agent-key")})
            m = self.app_mode
            if m == "timeout":
                raise httpx.ReadTimeout("timed out", request=request)
            if m == "connect":
                raise httpx.ConnectError("refused", request=request)
            if m.startswith("status:"):
                return httpx.Response(int(m.split(":")[1]), json={"error": "x"})
            if m == "notjson":
                return httpx.Response(200, text="<html>")
            body = {"shop": "teststore.myshopify.com", "storeFound": True, "storeIds": [7], "held": self.held, "complete": True}
            if m == "notfound":
                body = {"shop": "teststore.myshopify.com", "storeFound": False, "storeIds": [], "held": [], "complete": False}
            if m == "incomplete":
                body["complete"] = False
            if m == "malformed":
                body["held"] = [HELD]
            if m == "othershop":
                body["shop"] = "other.myshopify.com"
            return httpx.Response(200, json=body)
        path = request.url.path.split(f"/admin/api/{server.API_VERSION}/", 1)[-1]
        body = json.loads(request.content or b"{}") if request.content else {}
        if path == "graphql.json":
            q = body.get("query", "")
            v = body.get("variables") or {}
            if "productFresh" in q:
                pid = int(str(v["id"]).rsplit("/", 1)[-1])
                p = self.products[pid]
                return httpx.Response(200, json={"data": {"product": {
                    "id": v["id"], "title": p["title"], "descriptionHtml": "", "vendor": "", "productType": "",
                    "tags": [t.strip() for t in p["tags"].split(",") if t.strip()], "status": p["status"].upper(),
                    "handle": f"p{pid}", "updatedAt": "2026-12-14T00:00:00Z", "seo": {"title": None, "description": None},
                    "options": [], "variantsCount": {"count": 0},
                    "variants": {"pageInfo": {"hasNextPage": False}, "nodes": []}}}})
            if "publications(" in q:
                return httpx.Response(200, json={"data": {"publications": {"nodes": [{"id": "gid://shopify/Publication/1", "name": "Online Store"}]}}})
            if "mutation" in q:
                self.writes.append(("graphql", {"query": q, "variables": v}))
                return httpx.Response(200, json={"data": {"publishablePublish": {"userErrors": [], "publishable": {"id": v.get("id")}}}})
            return httpx.Response(200, json={"data": {}})
        if request.method in ("PUT", "POST", "DELETE"):
            self.writes.append((f"{request.method} {path}", body))
            if request.method == "PUT" and path.startswith("products/"):
                pid = int(path.split("/")[1].split(".")[0])
                prod = body.get("product") or {}
                for k in ("status", "title", "tags"):
                    if k in prod:
                        self.products[pid][k] = prod[k]
                return httpx.Response(200, json={"product": {"id": pid, **self.products[pid]}})
            return httpx.Response(200, json={"product": {"id": 999, **(body.get("product") or {})}})
        if request.method == "GET" and path.startswith("products/"):
            pid = int(path.split("/")[1].split(".")[0])
            return httpx.Response(200, json={"product": {"id": pid, **self.products[pid], "variants": [], "images": []}})
        return httpx.Response(200, json={})


_RealClient = httpx.AsyncClient
W = World()


def _client(*a, **kw):
    kw.pop("transport", None)
    return _RealClient(transport=httpx.MockTransport(W.handler))


server.httpx.AsyncClient = _client


def fresh(mode="ok", held=None):
    global W
    W = World()
    W.app_mode = mode
    if held is not None:
        W.held = [str(h) for h in held]
    server._hold_cache.update(held=None, at=0.0, error=None, err_at=0.0)
    os.environ["ETO_AGENT_KEY"] = KEY
    os.environ.pop("ETO_DRAFT_HOLD_CHECK", None)


def run(coro):
    return asyncio.run(coro)


def update(**kw):
    return run(server.shopify_update_product(server.UpdateProductInput(**kw)))


def product_puts():
    return [w for w in W.writes if w[0].startswith("PUT products/")]


all_outputs = []


def out(x):
    all_outputs.append(str(x))
    return x


async def floor_probe(kind, *a, **kw):
    try:
        if kind == "rest":
            await server._request(*a, **kw)
        else:
            await server._graphql(*a, **kw)
        return None
    except server.DraftHoldRefused as e:
        return str(e)


print("update_product")
fresh()
r = out(update(product_id=HELD, status="active"))
check("held -> ACTIVE refused, nothing sent", r.startswith("Error: NOT WRITTEN") and server.HELD_SENTENCE in r and not W.writes, r[:200])
check("  the app was asked with the key and the shop", W.app_calls and W.app_calls[0]["key"] == KEY
      and W.app_calls[0]["shop"] == "teststore.myshopify.com" and W.app_calls[0]["path"] == server.HOLD_PATH)
fresh()
r = out(update(product_id=HELD, status="ACTIVE", title="New"))
check("held -> ACTIVE + title: refused whole (title not sent either)", "NOT WRITTEN" in r and not W.writes, r[:200])
fresh()
r = out(update(product_id=HELD, status="unlisted"))
check("held -> UNLISTED refused", "NOT WRITTEN" in r and not W.writes, r[:200])
fresh()
r = out(update(product_id=HELD, published_at="2030-01-01T09:00:00Z", status="active"))
check("held -> scheduled publish refused, nothing sent", "NOT WRITTEN" in r and not W.writes, r[:200])
fresh()
r = out(update(product_id=HELD, published_at="2020-01-01T09:00:00Z"))
check("held -> published_at now/past refused", "NOT WRITTEN" in r and not W.writes, r[:200])
fresh()
r = out(update(product_id=FREE, status="active"))
check("not held -> ACTIVE sent and read back", len(product_puts()) == 1 and product_puts()[0][1]["product"]["status"] == "active"
      and not r.startswith("Error"), r[:200])
fresh()
r = out(update(product_id=HELD, title="Better title", tags="a, b"))
check("held -> title + tags (no status): sent, the app never asked", len(product_puts()) == 1 and not W.app_calls and not r.startswith("Error"), r[:200])
fresh()
r = out(update(product_id=HELD, status="archived"))
check("held -> archive: sent, the app never asked", len(product_puts()) == 1 and not W.app_calls and not r.startswith("Error"), r[:200])
fresh()
r = out(update(product_id=HELD, status="draft"))
check("held -> draft: sent", len(product_puts()) == 1 and not W.app_calls, r[:200])

print("the hold list cannot be read: live refused, the rest works")
for mode in ["timeout", "connect", "status:500", "status:401", "status:403", "status:429", "notjson", "notfound",
             "incomplete", "malformed", "othershop"]:
    fresh(mode)
    r = out(update(product_id=FREE, status="active"))
    ok = r.startswith("Error: NOT WRITTEN") and server.UNREADABLE_SENTENCE in r and not W.writes
    check(f"{mode}: ACTIVE refused, nothing sent", ok, r[:220])
    r2 = out(update(product_id=FREE, status="archived"))
    check(f"{mode}: archive still sent", len(product_puts()) == 1 and not r2.startswith("Error"), r2[:200])
    r3 = out(update(product_id=FREE, title="T2", status="draft"))
    check(f"{mode}: title + draft still sent", len(product_puts()) == 2 and not r3.startswith("Error"), r3[:200])
fresh("status:401")
r = out(update(product_id=FREE, status="active"))
check("401 says the key was refused (expired/revoked), key not in it", "ETO_AGENT_KEY" in r and "expired" in r and KEY not in r, r[:220])
print("no key: the check is inactive (nothing blocked until the owner sets it)")
for keyval in ("", "   "):
    fresh()
    os.environ["ETO_AGENT_KEY"] = keyval
    GRAB.lines.clear()
    r = out(update(product_id=HELD, status="active"))
    check(f"no key ({keyval!r}): held product ACTIVE is sent, app never asked", len(product_puts()) == 1
          and product_puts()[0][1]["product"]["status"] == "active" and not W.app_calls and not r.startswith("Error"), r[:220])
    check(f"no key ({keyval!r}): a warning per live write names the reason and the product",
          any(server.INACTIVE_SENTENCE in ln and str(HELD) in ln for ln in GRAB.lines), str(GRAB.lines[-3:]))
fresh()
os.environ["ETO_AGENT_KEY"] = ""
GRAB.lines.clear()
r = json.loads(out(run(server.shopify_bulk_publish_products(server.BulkPublishProductsInput(product_ids=[HELD, FREE])))))
check("no key: bulk publish goes ahead for all, nothing listed as held", r["succeeded"] == 2 and not r.get("held_as_draft")
      and not r.get("hold_not_checked") and not W.app_calls, json.dumps(r)[:300])
fresh()
os.environ["ETO_AGENT_KEY"] = ""
GRAB.lines.clear()
msg = run(floor_probe("gql", "mutation s($i: ProductSetInput!, $h: ProductSetIdentifiers) { productSet(input: $i, identifier: $h) { product { id } } }",
                      variables={"i": {"status": "ACTIVE"}, "h": {"handle": "x"}}))
check("no key: productSet by handle ACTIVE sent, warned", msg is None and len(W.writes) == 1
      and any(server.INACTIVE_SENTENCE in ln for ln in GRAB.lines), msg or str(GRAB.lines))
fresh()
os.environ["ETO_AGENT_KEY"] = ""
GRAB.lines.clear()
out(update(product_id=FREE, tags="x"))
check("no key: a tags write is sent and logs no hold warning", len(product_puts()) == 1
      and not any(server.INACTIVE_SENTENCE in ln for ln in GRAB.lines), str(GRAB.lines))
fresh("status:500")
r = out(update(product_id=FREE, status="active"))
check("key set + list unreadable: ACTIVE still refused (fail closed)", "NOT WRITTEN" in r and server.UNREADABLE_SENTENCE in r
      and not W.writes, r[:220])
fresh("notfound")
r = out(update(product_id=FREE, status="active"))
check("shop not in the key's account: refused and says so", "not a store of the EcomTakeover account" in r, r[:220])

print("schedule_product / bulk_publish_products")
fresh()
r = out(run(server.shopify_schedule_product(server.ScheduleProductInput(product_id=HELD, publication_id="gid://shopify/Publication/1", publish_date="2030-01-01T00:00:00Z"))))
check("schedule held: refused, nothing sent", "NOT WRITTEN" in r and server.HELD_SENTENCE in r and not W.writes, r[:200])
fresh()
r = out(run(server.shopify_schedule_product(server.ScheduleProductInput(product_id=FREE, publication_id="gid://shopify/Publication/1"))))
check("schedule not held: publishablePublish sent", len(W.writes) == 1 and "publishablePublish" in W.writes[0][1]["query"], r[:200])

fresh()
r = json.loads(out(run(server.shopify_bulk_publish_products(server.BulkPublishProductsInput(product_ids=[HELD, FREE, FREE2])))))
sent_for = sorted({int(str(w[1].get("variables", {}).get("id", "")).rsplit("/", 1)[-1]) for w in W.writes if w[0] == "graphql"}
                  | {int(w[0].split("/")[1].split(".")[0]) for w in W.writes if w[0].startswith("PUT products/")})
check("bulk publish mixed: only the held one refused, the rest published", r["failed"] == 1 and r["succeeded"] == 2
      and r.get("held_as_draft") == [HELD] and sent_for == [FREE, FREE2], json.dumps(r)[:300])
check("  one app read for the whole call", len(W.app_calls) == 1, str(len(W.app_calls)))
fresh("status:503")
r = json.loads(out(run(server.shopify_bulk_publish_products(server.BulkPublishProductsInput(product_ids=[FREE, FREE2])))))
check("bulk publish, list unreadable: nothing made live, all listed", r["succeeded"] == 0 and not W.writes
      and sorted(r.get("hold_not_checked", [])) == [FREE, FREE2], json.dumps(r)[:300])
check("  a failed read is asked at most once per HOLD_FAIL_SECONDS", len(W.app_calls) == 1, str(len(W.app_calls)))

print("bulk_edit_products (the optimisation chat's path)")
fresh()
r = json.loads(out(run(server.shopify_bulk_edit_products(server.BulkEditProductsInput(edits=[
    {"product_id": HELD, "status": "active"}, {"product_id": FREE, "status": "active"},
    {"product_id": FREE2, "title": "Renamed", "status": "draft"}])))))
puts = {int(w[0].split("/")[1].split(".")[0]): w[1]["product"] for w in product_puts()}
check("bulk edit mixed: held ACTIVE refused, the others sent", r["failed"] == 1 and r.get("held_as_draft") == [HELD]
      and set(puts) == {FREE, FREE2} and puts[FREE]["status"] == "active", json.dumps(r)[:300])
fresh("timeout")
r = json.loads(out(run(server.shopify_bulk_edit_products(server.BulkEditProductsInput(edits=[
    {"product_id": HELD, "status": "archived"}, {"product_id": FREE, "status": "draft", "tags": "x"},
    {"product_id": FREE2, "title": "T"}])))))
check("bulk edit archive / draft / title with the app down: all sent, app never asked",
      r["succeeded"] == 3 and len(product_puts()) == 3 and not W.app_calls, json.dumps(r)[:300])

print("the floor in _request / _graphql (paths no tool lists)")


async def floor(kind, *a, **kw):
    try:
        if kind == "rest":
            await server._request(*a, **kw)
        else:
            await server._graphql(*a, **kw)
        return None
    except server.DraftHoldRefused as e:
        return str(e)


G = lambda pid: f"gid://shopify/Product/{pid}"  # noqa: E731
cases = [
    ("REST PUT status active, held", "rest", ("PUT", f"products/{HELD}.json"), {"body": {"product": {"id": HELD, "status": "active"}}}, True),
    ("REST PUT published true, held", "rest", ("PUT", f"products/{HELD}.json"), {"body": {"product": {"published": True}}}, True),
    ("REST PUT published_at null (unpublish), held", "rest", ("PUT", f"products/{HELD}.json"), {"body": {"product": {"published_at": None}}}, False),
    ("REST product_listings PUT, held", "rest", ("PUT", f"product_listings/{HELD}.json"), {"body": {"product_listing": {}}}, True),
    ("REST create active (new product)", "rest", ("POST", "products.json"), {"body": {"product": {"title": "x", "status": "active"}}}, False),
    ("REST PUT status active, not held", "rest", ("PUT", f"products/{FREE}.json"), {"body": {"product": {"status": "active"}}}, False),
    ("productUpdate ACTIVE in variables, held", "gql", ("mutation u($p: ProductUpdateInput!) { productUpdate(product: $p) { product { id } } }",), {"variables": {"p": {"id": G(HELD), "status": "ACTIVE"}}}, True),
    ("productUpdate ACTIVE inline, held", "gql", (f'mutation {{ productUpdate(product: {{id: "{G(HELD)}", status: ACTIVE}}) {{ product {{ id }} }} }}',), {}, True),
    ("productUpdate DRAFT, held", "gql", ("mutation u($p: ProductUpdateInput!) { productUpdate(product: $p) { product { id } } }",), {"variables": {"p": {"id": G(HELD), "status": "DRAFT"}}}, False),
    ("productChangeStatus ACTIVE, held", "gql", ("mutation c($id: ID!) { productChangeStatus(productId: $id, status: ACTIVE) { product { id } } }",), {"variables": {"id": G(HELD)}}, True),
    ("productSet by handle ACTIVE, shop has holds", "gql", ("mutation s($i: ProductSetInput!, $h: ProductSetIdentifiers) { productSet(input: $i, identifier: $h) { product { id } } }",), {"variables": {"i": {"status": "ACTIVE"}, "h": {"handle": "x"}}}, True),
    ("productSet create ACTIVE (no id): new product", "gql", ("mutation s($i: ProductSetInput!) { productSet(input: $i) { product { id } } }",), {"variables": {"i": {"title": "n", "status": "ACTIVE"}}}, False),
    ("productCreate ACTIVE: new product", "gql", ("mutation c($p: ProductCreateInput!) { productCreate(product: $p) { product { id } } }",), {"variables": {"p": {"title": "n", "status": "ACTIVE"}}}, False),
    ("publishablePublish held", "gql", ("mutation p($id: ID!, $i: [PublicationInput!]!) { publishablePublish(id: $id, input: $i) { userErrors { message } } }",), {"variables": {"id": G(HELD), "i": [{"publicationId": "gid://shopify/Publication/1"}]}}, True),
    ("publishablePublishToCurrentChannel held", "gql", ("mutation p($id: ID!) { publishablePublishToCurrentChannel(id: $id) { userErrors { message } } }",), {"variables": {"id": G(HELD)}}, True),
    ("publishablePublish a collection", "gql", ("mutation p($id: ID!, $i: [PublicationInput!]!) { publishablePublish(id: $id, input: $i) { userErrors { message } } }",), {"variables": {"id": "gid://shopify/Collection/5", "i": [{"publicationId": "gid://shopify/Publication/1"}]}}, False),
    ("publishableUnpublish held (takes offline)", "gql", ("mutation p($id: ID!, $i: [PublicationInput!]!) { publishableUnpublish(id: $id, input: $i) { userErrors { message } } }",), {"variables": {"id": G(HELD), "i": [{"publicationId": "gid://shopify/Publication/1"}]}}, False),
    ("publicationUpdate add held", "gql", ("mutation u($id: ID!, $i: PublicationUpdateInput!) { publicationUpdate(id: $id, input: $i) { userErrors { message } } }",), {"variables": {"id": "gid://shopify/Publication/1", "i": {"publishablesToAdd": [G(HELD)]}}}, True),
    ("publicationUpdate remove held", "gql", ("mutation u($id: ID!, $i: PublicationUpdateInput!) { publicationUpdate(id: $id, input: $i) { userErrors { message } } }",), {"variables": {"id": "gid://shopify/Publication/1", "i": {"publishablesToRemove": [G(HELD)]}}}, False),
    ("productDuplicate held, no newStatus", "gql", ("mutation d($id: ID!) { productDuplicate(productId: $id, newTitle: \"c\") { newProduct { id } } }",), {"variables": {"id": G(HELD)}}, True),
    ("productDuplicate held as DRAFT", "gql", ("mutation d($id: ID!) { productDuplicate(productId: $id, newTitle: \"c\", newStatus: DRAFT) { newProduct { id } } }",), {"variables": {"id": G(HELD)}}, False),
    ("bulkOperationRunMutation productUpdate, shop has holds", "gql", ("mutation b($m: String!) { bulkOperationRunMutation(mutation: $m, stagedUploadPath: \"x\") { userErrors { message } } }",), {"variables": {"m": "mutation call($input: ProductInput!) { productUpdate(input: $input) { product { id } } }"}}, True),
    ("bulkOperationRunMutation tagsAdd", "gql", ("mutation b($m: String!) { bulkOperationRunMutation(mutation: $m, stagedUploadPath: \"x\") { userErrors { message } } }",), {"variables": {"m": "mutation call($id: ID!, $tags: [String!]!) { tagsAdd(id: $id, tags: $tags) { node { id } } }"}}, False),
    ("a read query naming status ACTIVE", "gql", ("query { products(first: 5, query: \"status:ACTIVE\") { nodes { id } } }",), {}, False),
    # reviewer 14-12-2026: the text match was too narrow
    ("R1 productChangeStatus status from a variable {s: ACTIVE}, held", "gql", ("mutation c($id: ID!, $s: ProductStatus!) { productChangeStatus(productId: $id, status: $s) { product { id } } }",), {"variables": {"id": G(HELD), "s": "ACTIVE"}}, True),
    ("R1b same, variable lower case 'unlisted'", "gql", ("mutation c($id: ID!, $s: ProductStatus!) { productChangeStatus(productId: $id, status: $s) { product { id } } }",), {"variables": {"id": G(HELD), "s": "unlisted"}}, True),
    ("R1c same with {s: DRAFT}", "gql", ("mutation c($id: ID!, $s: ProductStatus!) { productChangeStatus(productId: $id, status: $s) { product { id } } }",), {"variables": {"id": G(HELD), "s": "DRAFT"}}, False),
    ("R2 default value $s: ProductStatus = ACTIVE, no variable sent", "gql", ("mutation c($id: ID!, $s: ProductStatus = ACTIVE) { productChangeStatus(productId: $id, status: $s) { product { id } } }",), {"variables": {"id": G(HELD)}}, True),
    ("R3 comma between name and (", "gql", (f'mutation {{ productUpdate , (product: {{id: "{G(HELD)}", status: ACTIVE}}) {{ product {{ id }} }} }}',), {}, True),
    ("R3b comment between name and (", "gql", (f'mutation {{ productUpdate # note\n (product: {{id: "{G(HELD)}", status: ACTIVE}}) {{ product {{ id }} }} }}',), {}, True),
    ("R3c alias + newline before (", "gql", (f'mutation {{ x: productChangeStatus\n\n(productId: "{G(HELD)}", status: ACTIVE) {{ product {{ id }} }} }}',), {}, True),
    # re-review 14-12-2026: a value under another key is not a status (it was over-read before; R3d flipped on purpose)
    ("R3d 'Active' under another key in variables, held", "gql", ("mutation u($p: ProductUpdateInput!) { productUpdate(product: $p) { product { id } } }",), {"variables": {"p": {"id": G(HELD), "other": {"deep": ["Active"]}}}}, False),
    ("R3d2 status deep inside the input, held", "gql", ("mutation u($p: ProductUpdateInput!) { productUpdate(product: $p) { product { id } } }",), {"variables": {"p": {"id": G(HELD), "x": {"Status": " Active "}}}}, True),
    ("R3e lower-case 'mutation' keyword", "gql", (f'MUTATION {{ productUpdate(product: {{id: "{G(HELD)}", status: ACTIVE}}) {{ product {{ id }} }} }}',), {}, True),
    ("R3f productUpdate held, title only (no live word)", "gql", ("mutation u($p: ProductUpdateInput!) { productUpdate(product: $p) { product { id } } }",), {"variables": {"p": {"id": G(HELD), "title": "Inactive look"}}}, False),
    ("R4 REST published: 1, held", "rest", ("PUT", f"products/{HELD}.json"), {"body": {"product": {"published": 1}}}, True),
    ("R4b REST published: '1', held", "rest", ("PUT", f"products/{HELD}.json"), {"body": {"product": {"published": "1"}}}, True),
    ("R4c REST published: 'yes', held", "rest", ("PUT", f"products/{HELD}.json"), {"body": {"product": {"published": "yes"}}}, True),
    ("R4d REST published: 0 / '' / false / 'false', held", "rest", ("PUT", f"products/{HELD}.json"), {"body": {"product": {"published": 0, "published_at": "", "title": "x"}}}, False),
    ("R4e REST published: 'false', held", "rest", ("PUT", f"products/{HELD}.json"), {"body": {"product": {"published": "false"}}}, False),
    ("R4f REST status ' Active ' with spaces, held", "rest", ("PUT", f"products/{HELD}.json"), {"body": {"product": {"status": " Active "}}}, True),
    ("R5 REST status in params, held", "rest", ("PUT", f"products/{HELD}.json"), {"params": {"status": "active"}, "body": {"product": {"title": "x"}}}, True),
    ("R5b REST published=true in the path's query string, held", "rest", ("PUT", f"products/{HELD}.json?published=true"), {"body": {"product": {"title": "x"}}}, True),
    ("R5c REST products/{id} without .json, status active, held", "rest", ("PUT", f"products/{HELD}"), {"body": {"product": {"status": "active"}}}, True),
    ("R5d REST POST graphql.json carrying productChangeStatus ACTIVE, held", "rest", ("POST", "graphql.json"), {"body": {"query": "mutation c($id: ID!) { productChangeStatus(productId: $id, status: ACTIVE) { product { id } } }", "variables": {"id": G(HELD)}}}, True),
    ("R5e REST params status active, NOT held", "rest", ("PUT", f"products/{FREE}.json"), {"params": {"status": "active"}, "body": {"product": {"title": "x"}}}, False),
    # re-review 14-12-2026 (low 2): "active" as a tag, title, vendor or metafield value is not a status
    ("N1 tags ['active'], held", "gql", ("mutation u($p: ProductUpdateInput!) { productUpdate(product: $p) { product { id } } }",), {"variables": {"p": {"id": G(HELD), "tags": ["active", "summer"]}}}, False),
    ("N2 title 'Active', held", "gql", ("mutation u($p: ProductUpdateInput!) { productUpdate(product: $p) { product { id } } }",), {"variables": {"p": {"id": G(HELD), "title": "Active"}}}, False),
    ("N3 vendor 'ACTIVE', held", "gql", ("mutation u($p: ProductUpdateInput!) { productUpdate(product: $p) { product { id } } }",), {"variables": {"p": {"id": G(HELD), "vendor": "ACTIVE"}}}, False),
    ("N4 metafield value 'active' (key 'status'), held", "gql", ("mutation u($p: ProductUpdateInput!) { productUpdate(product: $p) { product { id } } }",), {"variables": {"p": {"id": G(HELD), "metafields": [{"namespace": "c", "key": "status", "type": "single_line_text_field", "value": "active"}]}}}, False),
    ("N5 productSet big product: variant option 'Active', status DRAFT, held", "gql", ("mutation s($i: ProductSetInput!) { productSet(input: $i) { product { id } } }",), {"variables": {"i": {"id": G(HELD), "status": "DRAFT", "variants": [{"optionValues": [{"optionName": "Fit", "name": "Active"}]}]}}}, False),
    ("N6 inline string literal title \"ACTIVE\", held", "gql", (f'mutation {{ productUpdate(product: {{id: "{G(HELD)}", title: "ACTIVE wear"}}) {{ product {{ id }} }} }}',), {}, False),
    ("N7 block string description with ACTIVE, held", "gql", (f'mutation {{ productUpdate(product: {{id: "{G(HELD)}", descriptionHtml: """status: ACTIVE"""}}) {{ product {{ id }} }} }}',), {}, False),
    ("N8 comment saying ACTIVE, status DRAFT, held", "gql", (f'mutation {{ productUpdate(product: {{id: "{G(HELD)}", status: DRAFT}}) # was ACTIVE\n {{ product {{ id }} }} }}',), {}, False),
    ("N9 escaped quote in a literal then inline ACTIVE, held", "gql", (f'mutation {{ productUpdate(product: {{id: "{G(HELD)}", title: "a \\"b\\" c", status: ACTIVE}}) {{ product {{ id }} }} }}',), {}, True),
    ("N10 status referenced through a variable named t: {t: 'active'}, held", "gql", ("mutation u($id: ID!, $t: ProductStatus!) { productUpdate(product: {id: $id, status: $t}) { product { id } } }",), {"variables": {"id": G(HELD), "t": "active"}}, True),
    ("N11 newStatus through a variable {n: 'ACTIVE'} on productDuplicate, held", "gql", ("mutation d($id: ID!, $n: ProductStatus) { productDuplicate(productId: $id, newTitle: \"c\", newStatus: $n) { newProduct { id } } }",), {"variables": {"id": G(HELD), "n": "ACTIVE"}}, True),
    ("N12 newStatus variable DRAFT, title 'Active copy', held", "gql", ("mutation d($id: ID!, $n: ProductStatus, $t: String!) { productDuplicate(productId: $id, newTitle: $t, newStatus: $n) { newProduct { id } } }",), {"variables": {"id": G(HELD), "n": "DRAFT", "t": "Active"}}, False),
    ("N13 status variable referenced after a comment, held", "gql", ("mutation c($id: ID!, $s: ProductStatus!) { productChangeStatus(productId: $id, status: # set it\n $s) { product { id } } }",), {"variables": {"id": G(HELD), "s": "ACTIVE"}}, True),
    ("N14 a string literal that hides a closing quote trick, inline UNLISTED after it, held", "gql", (f'mutation {{ productUpdate(product: {{id: "{G(HELD)}", title: "x # y", status: UNLISTED}}) {{ product {{ id }} }} }}',), {}, True),
]
for name, kind, args, kw, refused in cases:
    fresh()
    msg = run(floor(kind, *args, **kw))
    sent = len(W.writes)
    if refused:
        check(f"{name}: refused, nothing sent", msg is not None and sent == 0, msg or f"sent {sent}")
    else:
        check(f"{name}: sent", msg is None and (sent == 1 or kind == "gql" and args[0].lstrip().startswith("query")), msg or "")

fresh(held=[])
msg = run(floor("gql", "mutation s($i: ProductSetInput!, $h: ProductSetIdentifiers) { productSet(input: $i, identifier: $h) { product { id } } }",
                variables={"i": {"status": "ACTIVE"}, "h": {"handle": "x"}}))
check("productSet by handle, the shop has no holds: sent", msg is None and len(W.writes) == 1, msg or "")
fresh(held=[])
msg = run(floor("gql", "mutation b($m: String!) { bulkOperationRunMutation(mutation: $m, stagedUploadPath: \"x\") { userErrors { message } } }",
                variables={"m": "mutation call($input: ProductInput!) { productUpdate(input: $input) { product { id } } }"}))
check("bulk operation that can set live, no holds: sent", msg is None and len(W.writes) == 1, msg or "")
fresh("status:500", held=[])
msg = run(floor("gql", "mutation s($i: ProductSetInput!, $h: ProductSetIdentifiers) { productSet(input: $i, identifier: $h) { product { id } } }",
                variables={"i": {"status": "ACTIVE"}, "h": {"handle": "x"}}))
check("productSet by handle, list unreadable: refused", msg is not None and server.UNREADABLE_SENTENCE in msg and not W.writes, msg or "")

print("cache")
fresh()
run(floor("rest", "PUT", f"products/{FREE}.json", body={"product": {"status": "active"}}))
run(floor("rest", "PUT", f"products/{FREE2}.json", body={"product": {"status": "active"}}))
check("two live writes within the cache time: one app read", len(W.app_calls) == 1, str(len(W.app_calls)))
W.held = [str(FREE)]  # a hold set in the app meanwhile
server._hold_cache["at"] -= server.HOLD_CACHE_SECONDS + 1
msg = run(floor("rest", "PUT", f"products/{FREE}.json", body={"product": {"status": "active"}}))
check("after the cache time: read again, the new hold refuses", len(W.app_calls) == 2 and msg and server.HELD_SENTENCE in msg, msg or "")
check("cache time is at most 60 s", 0 < server.HOLD_CACHE_SECONDS <= 60)
fresh("status:500")
run(floor("rest", "PUT", f"products/{FREE}.json", body={"product": {"status": "active"}}))
W.app_mode = "ok"
msg = run(floor("rest", "PUT", f"products/{FREE}.json", body={"product": {"status": "active"}}))
check("a failed read is remembered only briefly (still refused at once)", msg is not None and len(W.app_calls) == 1, msg or "")
server._hold_cache["err_at"] -= server.HOLD_FAIL_SECONDS + 1
msg = run(floor("rest", "PUT", f"products/{FREE}.json", body={"product": {"status": "active"}}))
check("after it: asked again and the good answer lets the write go", msg is None and len(W.app_calls) == 2, msg or "")
fresh()
run(floor("rest", "PUT", f"products/{FREE}.json", body={"product": {"status": "active"}}))
W.app_mode = "status:500"
server._hold_cache["at"] -= server.HOLD_CACHE_SECONDS + 1
msg = run(floor("rest", "PUT", f"products/{FREE}.json", body={"product": {"status": "active"}}))
check("an old good list is never used after a failed re-read", msg is not None and server.UNREADABLE_SENTENCE in msg, msg or "")

print("start self-check")
fresh()
GRAB.lines.clear()
line = server._startup_hold_selfcheck()
check("start, key set, app answers: 'start read ok' with the count, one app read", "start read ok" in line
      and "1 product(s)" in line and len(W.app_calls) == 1, line)
check("  the start read does not fill the cache", server._hold_cache["held"] is None)
for mode in ("status:401", "timeout", "notfound"):
    fresh(mode)
    line = server._startup_hold_selfcheck()
    check(f"start, key set, {mode}: 'start read FAILED' with the reason, server keeps going", "start read FAILED" in line
          and "refused" in line, line)
fresh()
os.environ["ETO_AGENT_KEY"] = ""
line = server._startup_hold_selfcheck()
check("start, no key: says the check is inactive, app never asked", server.INACTIVE_SENTENCE in line and not W.app_calls, line)
fresh()
os.environ["ETO_DRAFT_HOLD_CHECK"] = "off"
line = server._startup_hold_selfcheck()
check("start, check off: says OFF, app never asked", "OFF" in line and not W.app_calls, line)
os.environ.pop("ETO_DRAFT_HOLD_CHECK", None)
all_outputs.extend(GRAB.lines)

print("switch")
fresh("status:500")
os.environ["ETO_DRAFT_HOLD_CHECK"] = "off"
msg = run(floor("rest", "PUT", f"products/{HELD}.json", body={"product": {"status": "active"}}))
check("ETO_DRAFT_HOLD_CHECK=off: the check is skipped (only by that explicit setting)", msg is None and not W.app_calls, msg or "")
os.environ.pop("ETO_DRAFT_HOLD_CHECK", None)

check("the key never appears in any answer", not any(KEY in o for o in all_outputs))

print()
if fouten:
    print(f"{len(fouten)} probe(s) FAILED:")
    for f in fouten:
        print("  - " + f)
    sys.exit(1)
print("all probes passed")
