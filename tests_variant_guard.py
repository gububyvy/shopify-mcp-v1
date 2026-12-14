"""Probes: a variants list sent to shopify_update_product never deletes variants by being short (round 5, 7-12-2026).

Shopify's REST product PUT REPLACES the variant list: every variant missing from `variants` is deleted, and a new
variant (no id) is created with inventory_management "shopify" and 0 stock. The Iris incident: a product of 104 read
as 100 (REST lists at most 100), the 100 sent back, 4 deleted. The rule:

- before a PUT that holds `variants`, the product's real variant ids and count are read through GraphQL;
- a list that leaves out an existing variant is refused (NOT WRITTEN, the missing ids named), unless
  delete_missing_variants is true, and then the result is read back;
- a product over 100 variants never gets a REST PUT with variants;
- a new variant gets its siblings' inventory_management / inventory_policy (refused when the siblings differ).

Run: SHOPIFY_STORE=teststore python tests_variant_guard.py
"""
import asyncio
import copy
import json
import os
import sys

import httpx

os.environ.setdefault("SHOPIFY_STORE", "teststore")
# These probes schedule products; the hold as draft check has its own probes (tests_draft_hold_guard.py).
os.environ.setdefault("ETO_DRAFT_HOLD_CHECK", "off")
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import server  # noqa: E402

PID = 777
fouten = []


def check(naam, ok, extra=""):
    print(("  OK   " if ok else "  FOUT ") + naam + (f"  [{extra}]" if (extra and not ok) else ""))
    if not ok:
        fouten.append(naam)


class RestStore:
    """One product of n variants with REST PUT semantics. Faults: guard_read_fails, put_ignores_delete (the PUT keeps
    the variants it should delete), put_tracks_new (new variants come out tracked whatever was sent),
    readback_fails (the read after the PUT fails), mixed_tracking (siblings differ), add_after_read (n: someone adds a
    variant right after guard read n), add_in_put (someone adds a variant during the PUT, Shopify keeps it),
    put_timeout ("after": the PUT lands, then times out; "before": it times out without landing)."""

    def __init__(self, n, **faults):
        self.f = faults
        self.title = "Old"
        self.next_id = 50000
        self.variants = []
        for i in range(n):
            tracked = bool(faults.get("mixed_tracking")) and i == 0
            self.variants.append({"id": 40000 + i, "price": "10.00", "option1": f"S{i}",
                                  "inventory_management": "shopify" if tracked else None,
                                  "inventory_policy": "deny", "inventory_quantity": 0})
        self.options = [{"id": 1, "name": "Size", "position": 1}]
        self.puts = []
        self.guard_reads = 0
        self.metafields = []

    def add_variant(self, opt):
        self.next_id += 1
        self.variants.append({"id": self.next_id, "price": "10.00", "option1": opt, "inventory_management": None,
                              "inventory_policy": "deny", "inventory_quantity": 5})

    def snap(self):
        return copy.deepcopy((self.title, self.variants, self.options, self.metafields))

    def ids(self):
        return [v["id"] for v in self.variants]

    async def request(self, method, path, params=None, body=None, _retried=False):
        if method == "GET" and path == f"products/{PID}.json":
            if self.f.get("get_fails_after_put") and self.puts:
                raise RuntimeError("read timeout")
            return {"product": {"id": PID, "title": self.title, "variants": copy.deepcopy(self.variants[:100]),
                                "images": []}}
        if method == "PUT" and path == f"products/{PID}.json":
            self.puts.append(copy.deepcopy(body))
            if self.f.get("put_timeout") == "before":
                raise httpx.ReadTimeout("timed out")
            if self.f.get("put_status"):
                code, msg = self.f["put_status"]
                req = httpx.Request("PUT", "https://teststore.myshopify.com/admin/api/2024-10/products.json")
                raise httpx.HTTPStatusError(str(code), request=req, response=httpx.Response(code, request=req, json={"errors": msg}))
            if len(self.variants) > 100:
                req = httpx.Request("PUT", "https://teststore.myshopify.com/admin/api/2024-10/products.json")
                resp = httpx.Response(422, request=req, json={"errors": {"base": [
                    "The product has more than 100 variants. Use the GraphQL API (2024-04 or later) to update it."]}})
                raise httpx.HTTPStatusError("422", request=req, response=resp)
            p = body["product"]
            if "title" in p:
                self.title = p["title"]
            if "options" in p:
                if any(not o.get("id") or "values" in o for o in p["options"]):
                    # Shopify rebuilds the options: every variant is deleted and created again (stock, links lost).
                    self.options = [{"id": 2, "name": p["options"][0].get("name", "Size"), "position": 1}]
                    rebuilt = []
                    for v in self.variants:
                        self.next_id += 1
                        rebuilt.append({**v, "id": self.next_id, "inventory_quantity": 0})
                    self.variants = rebuilt
                else:
                    for o in p["options"]:
                        for mine in self.options:
                            if mine["id"] == int(o["id"]) and "name" in o:
                                mine["name"] = o["name"]
            if "variants" in p:
                by_id = {v["id"]: v for v in self.variants}
                new_list = []
                for e in p["variants"]:
                    if e.get("id"):
                        v = by_id[int(e["id"])]
                        for k, val in e.items():
                            if k != "id":
                                v[k] = val
                        new_list.append(v)
                    else:
                        self.next_id += 1
                        im = "shopify" if self.f.get("put_tracks_new") else e.get("inventory_management", "shopify")
                        new_list.append({"id": self.next_id, "price": e.get("price", "0.00"),
                                         "option1": e.get("option1"), "inventory_management": im,
                                         "inventory_policy": e.get("inventory_policy", "deny"),
                                         "inventory_quantity": 0})
                if self.f.get("put_ignores_delete"):
                    kept = {v["id"] for v in new_list}
                    new_list += [v for v in self.variants if v["id"] not in kept]
                self.variants = new_list
            if self.f.get("add_in_put"):
                self.add_variant("Racer")
            if self.f.get("put_timeout") == "after":
                raise httpx.ReadTimeout("timed out")
            if self.f.get("put_502_after"):
                req = httpx.Request("PUT", "https://teststore.myshopify.com/admin/api/2024-10/products.json")
                raise httpx.HTTPStatusError("502", request=req, response=httpx.Response(502, request=req, text="Bad Gateway"))
            return {"product": {"id": PID, "title": self.title, "variants": copy.deepcopy(self.variants[:100])}}
        raise AssertionError(f"unexpected REST {method} {path}")

    async def graphql(self, query, variables=None, _retried=False):
        if "query productFresh" in query:
            # The fresh read after a REST write (8-12-2026): what the store keeps.
            if self.f.get("get_fails_after_put") and self.puts:
                raise RuntimeError("read timeout")
            return {"product": {"id": f"gid://shopify/Product/{PID}", "title": self.title, "status": "DRAFT",
                                "seo": {}, "options": [{"id": f"gid://shopify/ProductOption/{o['id']}", "name": o["name"],
                                                        "position": o["position"]} for o in self.options],
                                "variantsCount": {"count": len(self.variants)},
                                "variants": {"pageInfo": {"hasNextPage": len(self.variants) > 100},
                                             "nodes": [{"id": f"gid://shopify/ProductVariant/{v['id']}", "price": v["price"],
                                                        "compareAtPrice": v.get("compare_at_price"), "sku": v.get("sku"),
                                                        "barcode": v.get("barcode"),
                                                        "selectedOptions": [{"name": self.options[0]["name"], "value": v["option1"]}]}
                                                       for v in self.variants[:100]]}}}
        if "query variantGuard" in query:
            self.guard_reads += 1
            if self.f.get("guard_read_fails") or (self.f.get("readback_fails") and self.puts):
                raise RuntimeError("read timeout")
            start = int(variables.get("after") or 0)
            page = self.variants[start:start + 250]
            more = start + 250 < len(self.variants)
            if self.f.get("add_after_read") == self.guard_reads and not more:
                snap = copy.deepcopy(self.variants)
                self.add_variant("Late")
            else:
                snap = None
            return {"product": {"variantsCount": {"count": len(snap if snap is not None else self.variants)},
                                "options": [{"id": f"gid://shopify/ProductOption/{o['id']}", "name": o["name"],
                                             "position": o["position"]} for o in self.options],
                                "variants": {"pageInfo": {"hasNextPage": more, "endCursor": str(start + 250) if more else None},
                                             "nodes": [{"id": f"gid://shopify/ProductVariant/{v['id']}",
                                                        "inventoryPolicy": v["inventory_policy"].upper(),
                                                        "inventoryItem": {"tracked": v["inventory_management"] == "shopify"},
                                                        "selectedOptions": [{"name": "Size", "value": v["option1"]}]}
                                                       for v in page]}}}
        if "query optionGuard" in query:
            if self.f.get("option_read_fails"):
                raise RuntimeError("read timeout")
            return {"product": {"variantsCount": {"count": len(self.variants)},
                                "options": [{"id": f"gid://shopify/ProductOption/{o['id']}", "name": o["name"],
                                             "position": o["position"]} for o in self.options]}}
        if "metafieldsSet" in query:
            self.metafields += copy.deepcopy(variables["metafields"])
            return {"metafieldsSet": {"metafields": variables["metafields"], "userErrors": []}}
        raise AssertionError(f"unexpected GraphQL {query[:60]}")


def install(s):
    server._request = s.request
    server._graphql = s.graphql


def upd(**kw):
    return asyncio.run(server.shopify_update_product(server.UpdateProductInput(product_id=PID, **kw)))


def full_list(s, **extra):
    return [{"id": v["id"], **extra} for v in s.variants]


print("a short variant list never deletes")

# G1. The Iris shape: 104 variants, the caller sends the 100 REST showed. Refused, nothing written, no PUT.
s = RestStore(104); install(s); before = s.snap()
out = upd(title="New", variants=full_list(s, price="12.00")[:100])
check("Iris shape (104, 100 sent): NOT WRITTEN, nothing written, no PUT", out.startswith("Error: NOT WRITTEN")
      and s.snap() == before and not s.puts, out[:300])
check("  ... names the 4 missing variants", all(str(40000 + i) in out for i in range(100, 104)), out[:400])

# G2. 10 variants, the caller sends 8: refused, the 2 named, nothing written.
s = RestStore(10); install(s); before = s.snap()
out = upd(variants=full_list(s, price="12.00")[:8])
check("10 variants, 8 sent: NOT WRITTEN, the 2 named, no PUT", out.startswith("Error: NOT WRITTEN") and "40008" in out
      and "40009" in out and s.snap() == before and not s.puts, out[:300])
check("  ... says to send the missing ids", "send" in out.lower() and "id" in out, out[:300])
check("  ... mentions delete_missing_variants only as a real delete", "delete_missing_variants" in out
      and "only if you really want to delete" in out.lower(), out[:400])

# G3. delete_missing_variants: true deletes them and reads the result back.
s = RestStore(10); install(s)
out = upd(variants=full_list(s, price="12.00")[:8], delete_missing_variants=True)
check("delete_missing_variants: the 2 deleted, verified", not out.startswith("Error") and s.ids() == [40000 + i for i in range(8)]
      and '"deleted": 2' in out.replace(" ", "").replace('"deleted":2', '"deleted": 2'), out[:400])

# G4. delete_missing_variants, but Shopify keeps them: never reported as deleted.
s = RestStore(10, put_ignores_delete=True); install(s)
out = upd(variants=full_list(s)[:8], delete_missing_variants=True)
check("delete asked, Shopify kept them: an error that names them", out.startswith("Error") and "40008" in out, out[:300])

# G5. A normal full list: one PUT, unchanged behaviour, the result checked.
s = RestStore(10); install(s)
out = upd(title="New", variants=full_list(s, price="12.00"))
check("full list: written, prices set, nothing deleted", not out.startswith("Error") and s.title == "New"
      and len(s.variants) == 10 and all(v["price"] == "12.00" for v in s.variants) and len(s.puts) == 1, out[:300])

# G6. The variants of the product could not be read: refused, nothing written.
s = RestStore(10, guard_read_fails=True); install(s); before = s.snap()
out = upd(title="New", variants=full_list(s))
check("variant ids unreadable: NOT WRITTEN, no PUT", out.startswith("Error: NOT WRITTEN") and s.snap() == before and not s.puts, out[:300])

# G7. A variant id that is not on the product: refused.
s = RestStore(10); install(s); before = s.snap()
out = upd(variants=full_list(s) + [{"id": 123, "price": "1.00"}])
check("foreign variant id: NOT WRITTEN", out.startswith("Error: NOT WRITTEN") and "123" in out and s.snap() == before, out[:300])

# G8. An empty list: refused (it would delete everything).
s = RestStore(10); install(s); before = s.snap()
out = upd(variants=[], delete_missing_variants=True)
check("empty list: NOT WRITTEN even with delete_missing_variants", out.startswith("Error: NOT WRITTEN") and s.snap() == before, out[:300])

# G9. A product over 100 variants never gets a REST PUT with variants, also with the full list.
s = RestStore(104); install(s)
out = upd(variants=full_list(s)[:100], delete_missing_variants=True)
check("over 100 + delete_missing_variants: NOT WRITTEN, no PUT", out.startswith("Error: NOT WRITTEN") and not s.puts, out[:300])

# G10. The read-back after the PUT fails: never success.
s = RestStore(10, readback_fails=True); install(s)
out = upd(variants=full_list(s, price="12.00"))
check("read-back after the PUT fails: UNKNOWN, not success", out.startswith("Error: UNKNOWN"), out[:300])

print("new variants get their siblings' inventory settings")

# N1. A new variant (no id): created untracked like its siblings, verified.
s = RestStore(3); install(s)
out = upd(variants=full_list(s) + [{"option1": "XL", "price": "10.00"}])
new = [v for v in s.variants if v["id"] > 50000]
check("new variant: inventory_management copied (None), verified", not out.startswith("Error") and len(new) == 1
      and new[0]["inventory_management"] is None and new[0]["inventory_policy"] == "deny", out[:300] + json.dumps(new))
sent = s.puts[-1]["product"]["variants"][-1] if s.puts else {}
check("  ... sent explicitly in the PUT", "inventory_management" in sent and sent["inventory_management"] is None, json.dumps(sent))

# N2. Shopify tracks it anyway: the answer says so.
s = RestStore(3, put_tracks_new=True); install(s)
out = upd(variants=full_list(s) + [{"option1": "XL", "price": "10.00"}])
check("new variant came out tracked: an error that says so", out.startswith("Error") and "inventory" in out, out[:300])

# N3. Siblings differ and the caller says nothing: refused.
s = RestStore(3, mixed_tracking=True); install(s); before = s.snap()
out = upd(variants=full_list(s) + [{"option1": "XL", "price": "10.00"}])
check("siblings differ: NOT WRITTEN", out.startswith("Error: NOT WRITTEN") and s.snap() == before, out[:300])
# ... but an explicit value from the caller is kept.
s = RestStore(3, mixed_tracking=True); install(s)
out = upd(variants=full_list(s) + [{"option1": "XL", "price": "10.00", "inventory_management": None}])
check("  ... an explicit value from the caller is used", not out.startswith("Error"), out[:300])

# N4. No variants in the call: no guard read, unchanged behaviour.
s = RestStore(3); install(s)
out = upd(title="Only title")
check("no variants in the call: one PUT, no guard read", not out.startswith("Error") and s.title == "Only title"
      and s.guard_reads == 0, out[:300])

print("round 6: race, id-less matches, a PUT that errors, options")

MF = [{"namespace": "custom", "key": "k", "value": "v", "type": "single_line_text_field"}]

# R1. A variant is added during the call (after the guard read, e.g. while metafields are set): refused before the
# PUT, the new variant kept, nothing of the product written, the metafields that were set named.
s = RestStore(10, add_after_read=1); install(s)
out = upd(title="New", variants=full_list(s, price="12.00"), metafields=MF)
late = [v for v in s.variants if v["option1"] == "Late"]
check("race: variant added during the call: NOT WRITTEN, no PUT, the new variant still there",
      out.startswith("Error: NOT WRITTEN") and not s.puts and len(late) == 1 and s.title == "Old", out[:300])
check("  ... names the added variant and says the metafields were set", late and str(late[0]["id"]) in out
      and "metafield" in out.lower(), out[:400])

# R2. Someone adds a variant during the PUT and Shopify keeps it: never "verified".
s = RestStore(10, add_in_put=True); install(s)
out = upd(variants=full_list(s, price="12.00"))
check("race inside the PUT: not reported as verified", out.startswith("Error") and "verified" not in out, out[:300])

# M1. A list without ids, sent with delete_missing_variants, that would wipe and recreate every variant: refused,
# each entry pointed at its variant.
s = RestStore(10); install(s); before = s.snap()
out = upd(variants=[{"option1": v["option1"], "price": "12.00"} for v in s.variants], delete_missing_variants=True)
check("id-less list with the flag: NOT WRITTEN, no PUT", out.startswith("Error: NOT WRITTEN") and not s.puts
      and s.snap() == before, out[:300])
check("  ... says which variant it is and to send its id", "40000" in out and "send its id" in out, out[:300])

# M2. One id-less entry matching an existing variant inside an otherwise full list: refused.
s = RestStore(5); install(s); before = s.snap()
out = upd(variants=full_list(s) + [{"option1": "s3", "price": "9.00"}])
check("id-less entry with the options of variant 40003 (case/space differ): refused", out.startswith("Error: NOT WRITTEN")
      and "40003" in out and s.snap() == before, out[:300])

# M3. An id-less entry without any option value: refused.
s = RestStore(3); install(s); before = s.snap()
out = upd(variants=full_list(s) + [{"price": "9.00"}])
check("id-less entry without option values: refused", out.startswith("Error: NOT WRITTEN") and s.snap() == before, out[:300])

# M4. Two id-less entries with the same options: refused.
s = RestStore(3); install(s); before = s.snap()
out = upd(variants=full_list(s) + [{"option1": "XL"}, {"option1": "xl "}])
check("two new entries with the same options: refused", out.startswith("Error: NOT WRITTEN") and s.snap() == before, out[:300])

# T1. The PUT times out after the delete landed: the answer says what happened, never "try again".
s = RestStore(10, put_timeout="after"); install(s)
out = upd(variants=full_list(s)[:8], delete_missing_variants=True)
check("timeout after the delete landed: reports the delete, not 'try again'", "try again" not in out.lower()
      and "40008" in out and "deleted" in out.lower() and len(s.variants) == 8, out[:400])
# T2. The PUT times out before anything landed: says the variants are unchanged.
s = RestStore(10, put_timeout="before"); install(s)
out = upd(variants=full_list(s)[:8], delete_missing_variants=True)
check("timeout before anything landed: says the variants are unchanged", "try again" not in out.lower()
      and "unchanged" in out.lower() and len(s.variants) == 10, out[:400])
# T3. The PUT times out and the read after it fails too: UNKNOWN.
s = RestStore(10, put_timeout="after", readback_fails=True); install(s)
out = upd(variants=full_list(s)[:8], delete_missing_variants=True)
check("timeout + read fails: UNKNOWN, check before writing again", out.startswith("Error: UNKNOWN"), out[:300])

# O1. options without an id: refused (a REST write with them rebuilds every variant).
s = RestStore(5); install(s); before = s.snap()
out = upd(options=[{"name": "Size"}])
check("options without id: NOT WRITTEN, no PUT", out.startswith("Error: NOT WRITTEN") and not s.puts and s.snap() == before, out[:300])
check("  ... names replace_options as the way to really replace", "replace_options" in out, out[:300])
# O2. options with an id and a values list: refused.
s = RestStore(5); install(s); before = s.snap()
out = upd(options=[{"id": 1, "name": "Size", "values": ["S", "M"]}])
check("options with values: NOT WRITTEN", out.startswith("Error: NOT WRITTEN") and s.snap() == before, out[:300])
# O3. replace_options: true: written, and the answer says which variants were removed and created.
s = RestStore(5); install(s)
out = upd(options=[{"name": "Size"}], replace_options=True)
check("replace_options: written, the 5 removed variants named", len(s.puts) == 1 and "40000" in out and "40004" in out
      and "removed" in out.lower(), out[:500])
# O3b. replace_options with a future publish date (the schedule path): the removed variants are reported there too.
s = RestStore(5); install(s)
async def _pub():
    return "gid://shopify/Publication/1"
server._get_online_store_publication_id = _pub
_g = s.graphql
async def _gql(query, variables=None, _retried=False):
    if "publishablePublish" in query:
        return {"publishablePublish": {"publishable": {"id": "x"}, "userErrors": []}}
    return await _g(query, variables)
server._graphql = _gql
out = upd(options=[{"name": "Size"}], replace_options=True, status="active", published_at="2099-01-01T00:00:00Z")
check("replace_options + schedule: the removed variants reported", "_options_replaced" in out and "40000" in out, out[:400])
# O3c. replace_options and the PUT times out: what happened is reported, never "try again".
s = RestStore(5, put_timeout="before"); install(s)
out = upd(options=[{"name": "Size"}], replace_options=True)
check("replace_options + timeout: reported, not 'try again'", out.startswith("Error") and "try again" not in out.lower()
      and "removed" in out, out[:400])

# O4. An option rename with its id: unchanged behaviour, no guard read needed.
s = RestStore(5); install(s)
out = upd(options=[{"id": 1, "name": "Taille"}])
check("option rename by id: written, no variant deleted", not out.startswith("Error") and s.options[0]["name"] == "Taille"
      and [v["id"] for v in s.variants] == [40000 + i for i in range(5)], out[:300])
# O5. replace_options without options: refused.
s = RestStore(5); install(s)
out = upd(title="x", replace_options=True)
check("replace_options without options: NOT WRITTEN", out.startswith("Error: NOT WRITTEN") and not s.puts, out[:300])

print("round 7: a refused write is never 'written'; partial options lists")

# E1. Shopify refuses the PUT (422 price is invalid): NOT WRITTEN, Shopify's reason, no read-back claims.
s = RestStore(10, put_status=(422, {"price": ["is invalid"]})); install(s); before = s.snap()
out = upd(variants=full_list(s, price="abc"))
check("422 'price is invalid': NOT WRITTEN: Shopify refused", out.startswith("Error: NOT WRITTEN: Shopify refused")
      and "price" in out and "WRITTEN, BUT" not in out and s.snap()[1] == before[1], out[:300])
# E2. 403 and 404: the same.
for code in (400, 403, 404):
    s = RestStore(5, put_status=(code, "nope")); install(s)
    out = upd(variants=full_list(s, price="12.00"))
    check(f"{code}: NOT WRITTEN: Shopify refused", out.startswith("Error: NOT WRITTEN: Shopify refused"), out[:200])
# E3. A 502 after the write landed: the sent fields are read back and all match: written, the answer lost.
s = RestStore(10, put_502_after=True); install(s)
out = upd(title="New", variants=full_list(s, price="12.00"))
check("502 after landing, every field read back as sent: WRITTEN, BUT THE ANSWER WAS LOST",
      out.startswith("Error: WRITTEN, BUT THE ANSWER WAS LOST") and "read back" in out, out[:300])
# E4. A timeout before anything landed, prices only (nothing deleted or created): never 'WRITTEN'.
s = RestStore(10, put_timeout="before"); install(s)
out = upd(variants=full_list(s, price="12.00"))
check("timeout, prices not landed: not reported as written, the price named", "WRITTEN, BUT" not in out
      and not out.startswith("Error: WRITTEN") and "price" in out, out[:300])
# E5. A timeout after landing, but the fields cannot be read back: UNKNOWN (fields not read back).
s = RestStore(10, put_timeout="after", get_fails_after_put=True); install(s)
out = upd(variants=full_list(s, price="12.00"))
check("timeout + fields unreadable: UNKNOWN (fields not read back)", out.startswith("Error: UNKNOWN")
      and "not read back" in out and "WRITTEN, BUT" not in out, out[:300])
# E6. A timeout after landing with a field REST does not show (SEO title): UNKNOWN, that field named.
s = RestStore(10, put_timeout="after"); install(s)
out = upd(metafields_global_title_tag="SEO", variants=full_list(s, price="12.00"))
check("timeout + a field REST does not show: UNKNOWN, the field named", out.startswith("Error: UNKNOWN")
      and "metafields_global_title_tag" in out and "WRITTEN, BUT" not in out, out[:300])

# Q1. An options list with an id that is not on this product: refused.
s = RestStore(5); install(s); before = s.snap()
out = upd(options=[{"id": 99, "name": "Size"}])
check("option id not on the product: NOT WRITTEN", out.startswith("Error: NOT WRITTEN") and "99" in out
      and not s.puts and s.snap() == before, out[:300])
# Q2. A shorter options list (the product has 2 options, 1 sent): refused unless replace_options.
s = RestStore(5); s.options.append({"id": 3, "name": "Color", "position": 2}); install(s); before = s.snap()
out = upd(options=[{"id": 1, "name": "Taille"}])
check("1 of 2 options sent: NOT WRITTEN, the left-out option named", out.startswith("Error: NOT WRITTEN")
      and "Color" in out and not s.puts and s.snap() == before, out[:300])
s = RestStore(5); s.options.append({"id": 3, "name": "Color", "position": 2}); install(s)
out = upd(options=[{"id": 1, "name": "Taille"}], replace_options=True)
check("  ... with replace_options: written and the variants read back", len(s.puts) == 1 and "_options_replaced" in out, out[:300])
# Q3. All options with their ids: unchanged behaviour.
s = RestStore(5); s.options.append({"id": 3, "name": "Color", "position": 2}); install(s)
out = upd(options=[{"id": 1, "name": "Taille"}, {"id": 3, "name": "Couleur"}])
check("all options by id: written", not out.startswith("Error") and [o["name"] for o in s.options] == ["Taille", "Couleur"], out[:300])
# Q4. The options cannot be read: refused.
s = RestStore(5, option_read_fails=True); install(s)
out = upd(options=[{"id": 1, "name": "Taille"}])
check("options unreadable: NOT WRITTEN", out.startswith("Error: NOT WRITTEN") and not s.puts, out[:300])

print()
print(f"{len(fouten)} failures" if fouten else "all probes passed")
sys.exit(1 if fouten else 0)
