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
    readback_fails (the read after the PUT fails), mixed_tracking (siblings differ)."""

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
        self.puts = []
        self.guard_reads = 0

    def snap(self):
        return copy.deepcopy((self.title, self.variants))

    def ids(self):
        return [v["id"] for v in self.variants]

    async def request(self, method, path, params=None, body=None, _retried=False):
        if method == "GET" and path == f"products/{PID}.json":
            return {"product": {"id": PID, "title": self.title, "variants": copy.deepcopy(self.variants[:100]),
                                "images": []}}
        if method == "PUT" and path == f"products/{PID}.json":
            self.puts.append(copy.deepcopy(body))
            if len(self.variants) > 100:
                req = httpx.Request("PUT", "https://teststore.myshopify.com/admin/api/2024-10/products.json")
                resp = httpx.Response(422, request=req, json={"errors": {"base": [
                    "The product has more than 100 variants. Use the GraphQL API (2024-04 or later) to update it."]}})
                raise httpx.HTTPStatusError("422", request=req, response=resp)
            p = body["product"]
            if "title" in p:
                self.title = p["title"]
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
            return {"product": {"id": PID, "title": self.title, "variants": copy.deepcopy(self.variants[:100])}}
        raise AssertionError(f"unexpected REST {method} {path}")

    async def graphql(self, query, variables=None, _retried=False):
        if "query variantGuard" in query:
            self.guard_reads += 1
            if self.f.get("guard_read_fails") or (self.f.get("readback_fails") and self.guard_reads > 1):
                raise RuntimeError("read timeout")
            start = int(variables.get("after") or 0)
            page = self.variants[start:start + 250]
            more = start + 250 < len(self.variants)
            return {"product": {"variantsCount": {"count": len(self.variants)},
                                "variants": {"pageInfo": {"hasNextPage": more, "endCursor": str(start + 250) if more else None},
                                             "nodes": [{"id": f"gid://shopify/ProductVariant/{v['id']}",
                                                        "inventoryPolicy": v["inventory_policy"].upper(),
                                                        "inventoryItem": {"tracked": v["inventory_management"] == "shopify"}}
                                                       for v in page]}}}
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
check("  ... says how to delete on purpose", "delete_missing_variants" in out, out[:300])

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

print()
print(f"{len(fouten)} failures" if fouten else "all probes passed")
sys.exit(1 if fouten else 0)
