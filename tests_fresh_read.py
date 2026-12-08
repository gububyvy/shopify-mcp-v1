"""Probes: a product write is only "done" when a FRESH read shows it; REST reads can be stale (8-12-2026).

Incident 8-12-2026 (Harlow 79/103, Involts 13/32/46/103/169/299/302/303, Lavirel 21, Rose & Robb 70, Henecke
59/63/64): shopify_update_product answered with the new title and body, while shopify_get_product kept showing the
OLD title and an unchanged updated_at. Read-only check the same night: GraphQL showed the NEW title on the products
REST still showed old (Involts 299/302/303); the REST copy only caught up when the app wrote the product again (repair
tags, 04:10-04:16). So the write landed, and Shopify's REST product read served an old version. Any read-back through
REST (the push scripts, the connector's own failed-PUT report) then says "not written" for a write that landed, or,
worse, can say "written" for a write that did not land.

The rule:
- the answer of shopify_update_product is built from a GraphQL read AFTER the write (never from the input, never from
  REST's echo); every product field, SEO field, option name and variant field that can be read back is compared with
  what was sent; a difference is an error that names the fields; a read-back that fails is an UNKNOWN error;
- shopify_get_product cross-checks REST against GraphQL: fields where REST is behind come from GraphQL and are named
  in _rest_stale; when the check cannot run the answer says so (_fresh_check);
- Shopify userErrors and HTTP errors are errors, never a success with a side note (metafieldsSet userErrors and a
  metafield lookup that errored stop the call before the product is written);
- a variant list cut at 100 never deletes variants (covered in tests_variant_guard / tests_big_product; one probe here).

Run: SHOPIFY_STORE=teststore python tests_fresh_read.py
"""
import asyncio
import copy
import json
import os
import sys

import httpx

os.environ.setdefault("SHOPIFY_STORE", "teststore")
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import server  # noqa: E402

server.READ_BACK_RETRY_DELAY = 0  # the one extra read, without the wait

PID = 888
fouten = []


def check(naam, ok, extra=""):
    print(("  OK   " if ok else "  FOUT ") + naam + (f"  [{extra}]" if (extra and not ok) else ""))
    if not ok:
        fouten.append(naam)


def _err(code, msg):
    req = httpx.Request("PUT", "https://teststore.myshopify.com/admin/api/2024-10/products.json")
    return httpx.HTTPStatusError(str(code), request=req, response=httpx.Response(code, request=req, json={"errors": msg}))


class Shop:
    """One product. `db` is what Shopify keeps (GraphQL reads it); `rest` is what REST GET serves.
    Faults:
      stale_rest        the PUT lands in db, REST GET keeps serving the version from before (the 8-12 incident);
      echo_not_saved    the PUT answers 200 with the sent values, nothing is kept;
      body_rewritten    Shopify keeps a different body (a tag dropped);
      variant_not_saved the variant fields of the PUT are not kept (the rest is);
      fresh_fails       every GraphQL productFresh read fails;
      fresh_fails_after_put  only the ones after the PUT fail;
      put_status        (code, msg): the PUT is refused;
      mf_user_errors    metafieldsSet answers userErrors;
      mf_lookup_fails   the metafield definition lookup errors;
      reformat_body     Shopify keeps the body with line breaks between the tags (same HTML);
      lag_reads         the first n fresh reads after the PUT still show the version from before;
      image_gql_null    GraphQL gives no image id for the variants (seen live on 7-12 for a big product);
      image_kept_other  Shopify links variants to image 1 whatever was sent;
      put_timeout_after the PUT lands, then the answer is lost (timeout).
    Like Shopify, the store normalises: the handle is handleized, prices are kept as "40.00", tags trimmed."""

    def __init__(self, n=6, **f):
        self.f = f
        self.db = {
            "title": "Raw Title", "body_html": "<p>raw</p>", "vendor": "V", "product_type": "Dress",
            "tags": ["a", "b"], "status": "draft", "handle": "raw-title", "updated": "2026-12-07T19:42:55-05:00",
            "seo": {"title": None, "description": None},
            "options": [{"id": 18094113685821, "name": "Size", "position": 1}],
            "variants": [{"id": 68386133410109 + i, "option1": s, "option2": None, "option3": None,
                          "price": "39.95", "compare_at_price": "79.95", "sku": f"SKU{i}", "barcode": None,
                          "inventory_policy": "deny", "inventory_management": None, "image_id": None}
                         for i, s in enumerate(["XS", "S", "M", "L", "XL", "2XL", "3XL", "4XL"][:n] +
                                               [f"X{k}" for k in range(max(0, n - 8))])],
        }
        self.rest = copy.deepcopy(self.db)
        self.before = copy.deepcopy(self.db)
        self.puts = []
        self.mf_sets = []
        self.fresh_reads = 0

    # ---------------- REST ----------------
    def _rest_product(self, p):
        return {"id": PID, "title": p["title"], "body_html": p["body_html"], "vendor": p["vendor"],
                "product_type": p["product_type"], "tags": ", ".join(p["tags"]), "status": p["status"],
                "handle": p["handle"], "updated_at": p["updated"], "published_at": None,
                "options": [{**o, "product_id": PID, "values": sorted({v[f"option{o['position']}"] for v in p["variants"]})}
                            for o in p["options"]],
                "variants": [{**copy.deepcopy(v), "product_id": PID, "title": v["option1"]} for v in p["variants"][:100]],
                "images": []}

    async def request(self, method, path, params=None, body=None, _retried=False):
        if method == "GET" and path == f"products/{PID}.json":
            return {"product": self._rest_product(self.rest)}
        if method == "PUT" and path == f"products/{PID}.json":
            self.puts.append(copy.deepcopy(body))
            if self.f.get("put_status"):
                raise _err(*self.f["put_status"])
            if len(self.db["variants"]) > 100 and "variants" in body["product"]:
                raise _err(422, {"base": ["The product has more than 100 variants. Use the GraphQL API."]})
            new = copy.deepcopy(self.db)
            p = body["product"]
            for k in ("title", "body_html", "vendor", "product_type", "status", "handle"):
                if k in p:
                    new[k] = p[k]
            if "handle" in p:
                new["handle"] = server._handleize(p["handle"])  # Shopify handleizes
            if "tags" in p:
                new["tags"] = [t.strip() for t in str(p["tags"]).split(",") if t.strip()]
            if "metafields_global_title_tag" in p:
                new["seo"]["title"] = p["metafields_global_title_tag"]
            if "metafields_global_description_tag" in p:
                new["seo"]["description"] = p["metafields_global_description_tag"]
            if self.f.get("body_rewritten") and "body_html" in p:
                new["body_html"] = p["body_html"].replace("<em>", "").replace("</em>", "")
            if self.f.get("reformat_body") and "body_html" in p:
                new["body_html"] = p["body_html"].replace("><", ">\n<")
            for o in p.get("options") or []:
                for mine in new["options"]:
                    if o.get("id") and mine["id"] == int(o["id"]) and "name" in o:
                        mine["name"] = o["name"]
            if "variants" in p and not self.f.get("variant_not_saved"):
                by_id = {v["id"]: v for v in new["variants"]}
                lst = []
                for e in p["variants"]:
                    v = by_id[int(e["id"])]
                    for k, val in e.items():
                        if k in ("price", "compare_at_price") and val is not None:
                            val = "%.2f" % float(val)  # Shopify keeps "40.00"
                        if k == "image_id" and self.f.get("image_kept_other"):
                            val = 1
                        if k != "id":
                            v[k] = val
                    lst.append(v)
                new["variants"] = lst
            new["updated"] = "2026-12-08T03:55:00-05:00"
            echo = self._rest_product(new)
            if not self.f.get("echo_not_saved"):
                self.before = copy.deepcopy(self.db)
                self.db = new
                if not self.f.get("stale_rest"):
                    self.rest = copy.deepcopy(new)
            if self.f.get("put_timeout_after"):
                raise httpx.ReadTimeout("timed out")
            return {"product": echo}
        raise AssertionError(f"unexpected REST {method} {path}")

    # ---------------- GraphQL ----------------
    async def graphql(self, query, variables=None, _retried=False):
        p = self.db
        if "query productFresh" in query and self.puts and self.f.get("lag_reads", 0) > 0:
            self.f["lag_reads"] -= 1
            p = self.before
        opts = [{"id": f"gid://shopify/ProductOption/{o['id']}", "name": o["name"], "position": o["position"]}
                for o in p["options"]]

        def sel(v):
            return [{"name": o["name"], "value": v[f"option{o['position']}"]} for o in p["options"]
                    if v.get(f"option{o['position']}") is not None]
        if "query productFresh" in query:
            self.fresh_reads += 1
            if self.f.get("fresh_fails") or (self.f.get("fresh_fails_after_put") and self.puts):
                raise RuntimeError("GraphQL errors: timeout")
            return {"product": {
                "id": f"gid://shopify/Product/{PID}", "title": p["title"], "descriptionHtml": p["body_html"],
                "vendor": p["vendor"], "productType": p["product_type"], "tags": list(p["tags"]),
                "status": p["status"].upper(), "handle": p["handle"],
                "updatedAt": p["updated"], "seo": dict(p["seo"]), "options": opts,
                "variantsCount": {"count": len(p["variants"])},
                "variants": {"pageInfo": {"hasNextPage": len(p["variants"]) > 100},
                             "nodes": [{"id": f"gid://shopify/ProductVariant/{v['id']}", "price": v["price"],
                                        "compareAtPrice": v["compare_at_price"], "sku": v["sku"],
                                        "barcode": v["barcode"], "inventoryPolicy": v["inventory_policy"].upper(),
                                        "image": (None if self.f.get("image_gql_null") or not v.get("image_id")
                                                  else {"id": f"gid://shopify/ProductImage/{v['image_id']}"}),
                                        "selectedOptions": sel(v)}
                                       for v in p["variants"][:100]]}}}
        if "query variantGuard" in query:
            start = int(variables.get("after") or 0)
            page = p["variants"][start:start + 100]
            more = start + 100 < len(p["variants"])
            return {"product": {"variantsCount": {"count": len(p["variants"])},
                                "options": opts,
                                "variants": {"pageInfo": {"hasNextPage": more, "endCursor": str(start + 100) if more else None},
                                             "nodes": [{"id": f"gid://shopify/ProductVariant/{v['id']}",
                                                        "inventoryPolicy": "DENY", "inventoryItem": {"tracked": False},
                                                        "selectedOptions": sel(v)} for v in page]}}}
        if "query optionGuard" in query:
            return {"product": {"variantsCount": {"count": len(p["variants"])}, "options": opts}}
        if "query variantsCount" in query:
            return {"product": {"variantsCount": {"count": len(p["variants"])}}}
        if "query getMfDef" in query:
            if self.f.get("mf_lookup_fails"):
                raise RuntimeError("GraphQL errors: internal error")
            return {"metafieldDefinitions": {"nodes": []}}
        if "metafieldsSet" in query:
            self.mf_sets.append(copy.deepcopy(variables["metafields"]))
            if self.f.get("mf_user_errors"):
                return {"metafieldsSet": {"metafields": [], "userErrors": [
                    {"field": ["metafields", "0", "value"], "message": "Value is invalid for type"}]}}
            return {"metafieldsSet": {"metafields": variables["metafields"], "userErrors": []}}
        raise AssertionError(f"unexpected GraphQL {query[:60]}")


def install(s):
    server._request = s.request
    server._graphql = s.graphql


def upd(**kw):
    return asyncio.run(server.shopify_update_product(server.UpdateProductInput(product_id=PID, **kw)))


def get():
    out = asyncio.run(server.shopify_get_product(server.GetProductInput(product_id=PID)))
    try:
        return json.loads(out)
    except json.JSONDecodeError:
        return {"_raw": out}


def size_only_payload(s, title="Women's Black V Neck Mini Dress", body="<h3>New</h3><p>Text <em>here</em></p>"):
    """The shape of the failing Harlow/Involts pushes: text + SEO + the one Size option + every variant unchanged."""
    return dict(title=title, body_html=body, metafields_global_title_tag=title,
                metafields_global_description_tag="SEO description",
                options=[{"id": o["id"], "name": o["name"]} for o in s.db["options"]],
                variants=[{"id": v["id"], "option1": v["option1"]} for v in s.db["variants"]])


def as_json(out):
    try:
        return json.loads(out)
    except json.JSONDecodeError:
        return None


print("size-only product, the 8-12 payload")

# F1. Shopify keeps everything: written, and the answer comes from the read after the write.
s = Shop(7); install(s)
out = upd(**size_only_payload(s)); r = as_json(out)
check("size-only push: written", r is not None and s.db["title"] == "Women's Black V Neck Mini Dress", out[:300])
check("  ... answer carries a GraphQL read-back of every sent field",
      r is not None and r.get("_read_back", {}).get("source", "").startswith("GraphQL")
      and r["_read_back"].get("differs") == [] and r["_read_back"].get("checked", 0) >= 5 + 7, out[:400])
check("  ... SEO read back too", r is not None and r.get("_seo", {}).get("description") == "SEO description", out[:300])

# F2. The incident: the write lands, REST GET stays on the old version.
s = Shop(7, stale_rest=True); install(s)
out = upd(**size_only_payload(s)); r = as_json(out)
check("stale REST: the write is reported written (GraphQL shows it)", r is not None and not out.startswith("Error")
      and r.get("title") == "Women's Black V Neck Mini Dress", out[:300])
g = get()
check("stale REST: get_product shows the NEW title, not REST's old one", g.get("title") == "Women's Black V Neck Mini Dress"
      and "<em>here</em>" in (g.get("body_html") or ""), json.dumps(g)[:300])
check("  ... and names what REST had behind", "title" in (g.get("_rest_stale") or {}).get("fields", [])
      and "body_html" in g["_rest_stale"]["fields"], json.dumps(g.get("_rest_stale"))[:300])
check("  ... updated_at is the fresh one", g.get("updated_at") == "2026-12-08T03:55:00-05:00", g.get("updated_at"))

# F3. The echo case: Shopify answers 200 with the sent values and keeps nothing.
s = Shop(7, echo_not_saved=True); install(s)
out = upd(**size_only_payload(s))
check("echo, nothing kept: an error, not the echoed title", out.startswith("Error") and "NOT AS SENT" in out
      and "title" in out and "body_html" in out, out[:400])
check("  ... the answer is not a product JSON with the sent title", as_json(out) is None, out[:200])

# F4. Title only, echo not kept.
s = Shop(7, echo_not_saved=True); install(s)
out = upd(title="New Title")
check("title-only, not kept: error naming title", out.startswith("Error") and "title" in out
      and "Raw Title" in out, out[:400])

# F5. Shopify keeps a different body: only body_html named.
s = Shop(7, body_rewritten=True); install(s)
out = upd(**size_only_payload(s))
check("body rewritten by Shopify: error names body_html only", out.startswith("Error") and "body_html" in out
      and "title (" not in out, out[:400])

# F6. Same HTML with line breaks between tags is the same body: no false alarm, answer shows Shopify's version.
s = Shop(7, reformat_body=True); install(s)
out = upd(**size_only_payload(s)); r = as_json(out)
check("line breaks between tags: not a difference", r is not None, out[:300])
check("  ... the body in the answer is Shopify's (with the line breaks), not the input",
      r is not None and ">\n<" in r.get("body_html", ""), (r or {}).get("body_html", "")[:200] if r else out[:200])

# F7. The read after the write fails: UNKNOWN, never "written".
s = Shop(7, fresh_fails_after_put=True); install(s)
out = upd(title="New Title")
check("read-back fails: UNKNOWN error", out.startswith("Error: UNKNOWN") and len(s.puts) == 1, out[:300])

# F8. Variant field not kept.
s = Shop(7, variant_not_saved=True); install(s)
pl = size_only_payload(s); pl["variants"] = [{"id": v["id"], "option1": v["option1"] + "-EU"} for v in s.db["variants"]]
out = upd(**pl)
check("variant option not kept: error names the variant field", out.startswith("Error") and "option1" in out, out[:400])

# F9. Variant price read back with money rules ("40" == "40.00").
s = Shop(7); install(s)
out = upd(variants=[{"id": v["id"], "price": "40"} for v in s.db["variants"]])
check("price 40 vs 40.00: no false alarm", as_json(out) is not None, out[:300])

print("errors from Shopify are errors")

# E1. metafieldsSet userErrors: error, and the product fields are not written.
s = Shop(7, mf_user_errors=True); install(s)
out = upd(title="New Title", metafields=[{"namespace": "custom", "key": "x", "value": "y", "type": "number_integer"}])
check("metafieldsSet userErrors: an error", out.startswith("Error") and "Value is invalid" in out, out[:300])
check("  ... and no product PUT", not s.puts and s.db["title"] == "Raw Title", out[:300])

# E2. Metafield definition lookup errors: error, nothing written.
s = Shop(7, mf_lookup_fails=True); install(s)
out = upd(title="New Title", metafields=[{"namespace": "shopify", "key": "color-pattern", "value": "Black"}])
check("metafield lookup errors: NOT WRITTEN", out.startswith("Error: NOT WRITTEN") and not s.puts and not s.mf_sets, out[:300])

# E3. The PUT is refused (422): error, Shopify's message in it.
s = Shop(7, put_status=(422, {"title": ["is too long"]})); install(s)
out = upd(title="New Title")
check("PUT 422: an error with Shopify's message", out.startswith("Error") and "too long" in out, out[:300])

print("reads")

# R1. Fresh product: no stale flag, SEO visible.
s = Shop(7); install(s)
g = get()
check("fresh: no _rest_stale, _fresh_check ok, _seo present", "_rest_stale" not in g and g.get("_fresh_check") == "ok"
      and "_seo" in g, json.dumps(g)[:300])

# R2. GraphQL check cannot run: REST data returned, flagged.
s = Shop(7, fresh_fails=True); install(s)
g = get()
check("fresh check fails: REST answer flagged, not an error", g.get("title") == "Raw Title"
      and str(g.get("_fresh_check", "")).startswith("failed"), json.dumps(g)[:300])

# R3. Variants stale in REST: the GraphQL values win, flagged.
s = Shop(7, stale_rest=True); install(s)
upd(variants=[{"id": v["id"], "option1": v["option1"] + "-EU"} for v in s.db["variants"]])
g = get()
check("stale REST variants: option values from GraphQL, flagged", g.get("variants", [{}])[0].get("option1") == "XS-EU"
      and "variants" in (g.get("_rest_stale") or {}).get("fields", []), json.dumps(g.get("_rest_stale"))[:300])

# R4. Same product, written differently by the two APIs (UTC vs -05:00, tags in another order, status case,
# body with line breaks): not stale.
s = Shop(7); install(s)
real = s.graphql


async def other_format(query, variables=None, _retried=False):
    d = await real(query, variables)
    if "query productFresh" in query:
        d["product"]["updatedAt"] = "2026-12-08T00:42:55Z"
        d["product"]["tags"] = ["b", "a"]
        d["product"]["descriptionHtml"] = "<p>raw</p>\n"
    return d
server._graphql = other_format
g = get()
check("same data, other formatting: no _rest_stale", "_rest_stale" not in g and g.get("_fresh_check") == "ok",
      json.dumps(g.get("_rest_stale"))[:300])

print("reviewer round (8-12): Shopify's own normalising, a lagging read, images, the timeout path")

# N1. A read that lags once: the one extra read settles it, no error.
s = Shop(7, lag_reads=1); install(s)
out = upd(title="New Title")
check("read lags once: written after the one extra read", as_json(out) is not None and s.fresh_reads >= 2, out[:300])
# N2. Lags twice: still an error (only one extra read).
s = Shop(7, lag_reads=2); install(s)
out = upd(title="New Title")
check("read lags twice: NOT AS SENT", out.startswith("Error: NOT AS SENT"), out[:300])
# N3. Handle sent the way a person writes it; Shopify keeps it handleized: no false alarm.
s = Shop(7); install(s)
out = upd(handle="Women's Black V-Neck Dress")
check("handle normalised by Shopify: written", as_json(out) is not None and s.db["handle"] == "womens-black-v-neck-dress", out[:300])
# N4. A really different handle kept: an error.
s = Shop(7, echo_not_saved=True); install(s)
out = upd(handle="totally-new")
check("handle not kept: error names handle", out.startswith("Error") and "handle" in out, out[:300])
# N5. Price "40" kept as "40.00", compare-at "80" as "80.00": no false alarm.
s = Shop(7); install(s)
out = upd(variants=[{"id": v["id"], "price": "40", "compare_at_price": "80"} for v in s.db["variants"]])
check("prices normalised by Shopify: written", as_json(out) is not None and s.db["variants"][0]["price"] == "40.00", out[:300])
# N6. image_id kept: checked, not in not_checked.
s = Shop(7); install(s)
out = upd(variants=[{"id": v["id"], "option1": v["option1"], "image_id": 555} for v in s.db["variants"]]); r = as_json(out)
check("image_id read back and checked", r is not None and not any("image_id" in x for x in r["_read_back"]["not_checked"])
      and r["_read_back"]["checked"] == 14, out[:300])
# N7. image_id not kept (another image): an error names it.
s = Shop(7, image_kept_other=True); install(s)
out = upd(variants=[{"id": v["id"], "image_id": 555} for v in s.db["variants"]])
check("image_id not kept: NOT AS SENT names image_id", out.startswith("Error: NOT AS SENT") and "image_id" in out, out[:300])
# N8. GraphQL gives no image id: not a difference (no proof either way), listed as not checked.
s = Shop(7, image_gql_null=True); install(s)
out = upd(variants=[{"id": v["id"], "image_id": 555} for v in s.db["variants"]]); r = as_json(out)
check("no image id from GraphQL: not an error, listed not_checked", r is not None
      and any("image_id" in x for x in r["_read_back"]["not_checked"]), out[:300])
# N9. inventory_policy read back (case-insensitive).
s = Shop(7); install(s)
out = upd(variants=[{"id": v["id"], "inventory_policy": "continue"} for v in s.db["variants"]]); r = as_json(out)
check("inventory_policy checked", r is not None and r["_read_back"]["checked"] == 7 and not r["_read_back"]["not_checked"], out[:300])
# N10. The push payload (option1 + image_id) lands, then the answer is lost: WRITTEN, not UNKNOWN.
s = Shop(7, put_timeout_after=True); install(s)
pl = size_only_payload(s); pl["variants"] = [{"id": v["id"], "option1": v["option1"], "image_id": 555} for v in s.db["variants"]]
out = upd(**pl)
check("timeout after landing, push payload: WRITTEN, BUT THE ANSWER WAS LOST", "WRITTEN, BUT THE ANSWER WAS LOST" in out, out[:400])
# N11. Stale REST with renamed option values: options[].values rebuilt from the fresh variants.
s = Shop(7, stale_rest=True); install(s)
upd(variants=[{"id": v["id"], "option1": v["option1"] + "-EU"} for v in s.db["variants"]])
g = get()
check("stale REST: options[].values rebuilt from Shopify's variants", sorted(g["options"][0]["values"])
      == sorted(v["option1"] for v in s.db["variants"]) and "XS" not in g["options"][0]["values"], json.dumps(g["options"])[:300])
# N12. Metafields set before a write that does not read back: the error says so.
s = Shop(7, echo_not_saved=True); install(s)
out = upd(title="New", metafields=[{"namespace": "custom", "key": "x", "value": "1", "type": "number_integer"}])
check("NOT AS SENT mentions the metafields already set", out.startswith("Error: NOT AS SENT") and "metafields" in out, out[:400])

print("over 100 variants")

# V1. 104 variants, the 100 REST shows sent back with delete_missing_variants: refused, no PUT, nothing lost.
s = Shop(104); install(s)
cut = [{"id": v["id"], "option1": v["option1"]} for v in s.db["variants"][:100]]
out = upd(title="New", variants=cut, delete_missing_variants=True)
check("104 variants, 100 sent with delete: NOT WRITTEN, no PUT, 104 kept", out.startswith("Error: NOT WRITTEN")
      and not s.puts and len(s.db["variants"]) == 104, out[:300])

print()
print(f"{len(fouten)} failures" if fouten else "all probes passed")
sys.exit(1 if fouten else 0)
