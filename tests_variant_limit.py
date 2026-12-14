"""Probes for products with more than 100 variants (7-12-2026).

Shopify's REST product endpoint refuses a product with more than 100 variants. The old fallback then wrote only
price/compare-at/sku/barcode/taxable/inventory policy, silently dropped everything else (title, body, options,
option1-3, image_id) and still answered "updated". The rule now: never an answer of success without a read-back;
anything that cannot be written refuses the whole call with nothing written; variants go in chunks of 250.

Nothing here talks to Shopify: _request and _graphql are replaced by an in-memory store.
Run: SHOPIFY_STORE=teststore python tests_variant_limit.py
"""
import asyncio
import copy
import json
import os
import sys

os.environ.setdefault("SHOPIFY_STORE", "teststore")
# These probes schedule products; the hold as draft check has its own probes (tests_draft_hold_guard.py).
os.environ.setdefault("ETO_DRAFT_HOLD_CHECK", "off")
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

import httpx  # noqa: E402
import server  # noqa: E402

PID = 15577740968253
fouten = []


def check(naam, ok, extra=""):
    print(("  OK   " if ok else "  FOUT ") + naam + (f"  [{extra}]" if (extra and not ok) else ""))
    if not ok:
        fouten.append(naam)


class FakeStore:
    """One product with n variants. Faults: fail_chunk (raise on that pvbu call), user_error_chunk, drop_writes
    (Shopify says ok but stores nothing), drop_chunk (the same, for that one chunk only), short_confirm (confirms one variant fewer), read_fails."""

    def __init__(self, n, **faults):
        self.title = "Old title"
        self.variants = {
            9000 + i: {"id": f"gid://shopify/ProductVariant/{9000 + i}", "price": "10.00", "compareAtPrice": None,
                       "sku": f"S{i}", "barcode": None, "taxable": True, "inventoryPolicy": "DENY",
                       "product": {"id": f"gid://shopify/Product/{PID}"}, "option1": f"O{i}"}
            for i in range(n)
        }
        self.faults = faults
        self.pvbu_calls = []
        self.rest_puts = []
        self.reads = 0

    def snapshot(self):
        return copy.deepcopy((self.title, self.variants))

    async def request(self, method, path, params=None, body=None, _retried=False):
        if method == "GET" and path == f"products/{PID}.json":
            vs = [{"id": int(k), "price": v["price"]} for k, v in list(self.variants.items())[:100]]
            return {"product": {"id": PID, "title": self.title, "variants": vs}}
        if method == "PUT" and path == f"products/{PID}.json":
            self.rest_puts.append(body)
            if len(self.variants) > 100:
                req = httpx.Request("PUT", "https://teststore.myshopify.com/admin/api/2025-01/products.json")
                resp = httpx.Response(422, request=req, json={"errors": {"base": [
                    "The product has more than 100 variants. Use the GraphQL API (2024-04 or later) to update it."]}})
                raise httpx.HTTPStatusError("422", request=req, response=resp)
            p = body["product"]
            if "title" in p:
                self.title = p["title"]
            return {"product": {"id": PID, "title": self.title}}
        raise AssertionError(f"unexpected REST {method} {path}")

    async def graphql(self, query, variables=None, _retried=False):
        if "query productFresh" in query:
            # The fresh read after a REST write (8-12-2026): what the store keeps.
            vs = list(self.variants.values())
            return {"product": {"id": f"gid://shopify/Product/{PID}", "title": self.title, "status": "DRAFT",
                                "seo": {}, "options": [{"id": "gid://shopify/ProductOption/1", "name": "Size", "position": 1}],
                                "variantsCount": {"count": len(vs)},
                                "variants": {"pageInfo": {"hasNextPage": len(vs) > 100},
                                             "nodes": [{"id": v["id"], "price": v["price"], "compareAtPrice": v["compareAtPrice"],
                                                        "sku": v["sku"], "barcode": v["barcode"],
                                                        "selectedOptions": [{"name": "Size", "value": v["option1"]}]}
                                                       for v in vs[:100]]}}}
        if "query optionGuard" in query:
            return {"product": {"variantsCount": {"count": len(self.variants)},
                                "options": [{"id": "gid://shopify/ProductOption/1", "name": "Size", "position": 1}]}}
        if "query variantGuard" in query:
            if self.faults.get("guard_fails"):
                raise RuntimeError("guard read timeout")
            ids = list(self.variants)
            start = int(variables.get("after") or 0)
            page = ids[start:start + 250]
            more = start + 250 < len(ids)
            return {"product": {"variantsCount": {"count": len(ids)},
                                "variants": {"pageInfo": {"hasNextPage": more, "endCursor": str(start + 250) if more else None},
                                             "nodes": [{"id": f"gid://shopify/ProductVariant/{i}", "inventoryPolicy": "DENY",
                                                        "inventoryItem": {"tracked": False}} for i in page]}}}
        if "productVariantsBulkUpdate" in query:
            n = len(self.pvbu_calls) + 1
            chunk = variables["variants"]
            self.pvbu_calls.append(len(chunk))
            if self.faults.get("fail_chunk") == n:
                raise RuntimeError("Shopify 502")
            # The call times out AFTER Shopify applied it (all, or only the first `landed_then_timeout` variants).
            lt = self.faults.get("landed_then_timeout")
            if lt and lt[0] == n:
                for e in chunk[:lt[1]]:
                    v = self.variants.get(int(e["id"].rsplit("/", 1)[-1]))
                    for k, val in e.items():
                        if k != "id":
                            v[k] = val
                raise httpx.ReadTimeout("timed out")
            if self.faults.get("user_error_chunk") == n:
                return {"productVariantsBulkUpdate": {"productVariants": None,
                                                      "userErrors": [{"field": ["variants"], "message": "bad"}]}}
            assert len(chunk) <= 250, "chunk over 250"
            done = []
            for e in chunk:
                vid = int(e["id"].rsplit("/", 1)[-1])
                v = self.variants.get(vid)
                if v is None:
                    continue
                if not self.faults.get("drop_writes") and self.faults.get("drop_chunk") != n:
                    for k, val in e.items():
                        if k != "id":
                            v[k] = val
                done.append({"id": e["id"]})
            if self.faults.get("short_confirm"):
                done = done[:-1]
            if self.faults.get("short_confirm_and_lost"):
                last = chunk[-1]["id"]
                self.variants[int(last.rsplit("/", 1)[-1])]["price"] = "10.00"
                done = done[:-1]
            return {"productVariantsBulkUpdate": {"productVariants": done, "userErrors": []}}
        if "variantsReadBack" in query:
            self.reads += 1
            if self.faults.get("read_fails"):
                raise RuntimeError("read timeout")
            assert len(variables["ids"]) <= 250
            return {"nodes": [copy.deepcopy(self.variants.get(int(i.rsplit("/", 1)[-1]))) for i in variables["ids"]]}
        if "variantsCount" in query:
            if self.faults.get("count_fails"):
                raise RuntimeError("no")
            return {"product": {"variantsCount": {"count": len(self.variants)}}}
        raise AssertionError(f"unexpected GraphQL {query[:60]}")


def install(store):
    server._request = store.request
    server._graphql = store.graphql


def run(coro):
    return asyncio.run(coro)


def upd(**kw):
    return run(server.shopify_update_product(server.UpdateProductInput(product_id=PID, **kw)))


def prices(n, price="12.95"):
    return [{"id": 9000 + i, "price": price} for i in range(n)]


print("update_product on a 130-variant product")

# 1. The evidence case: title + body + options + variants with option1 and image_id. Nothing may be written.
s = FakeStore(130); install(s); before = s.snapshot()
out = upd(title="New", body_html="<p>x</p>", options=[{"id": 1, "name": "Size"}],
          variants=[{"id": 9000 + i, "option1": f"N{i}", "image_id": 5} for i in range(130)])
check("evidence push (title/body/options/option1/image_id): refused", out.startswith("Error: NOT WRITTEN"), out[:200])
# Since round 4 such a call is planned against a full GraphQL read (tests_big_product.py); this fake store has none,
# so the plan cannot be made and nothing is written.
check("  ... says the product could not be read to plan it", "could not be read" in out, out[:200])
check("  ... nothing written", s.snapshot() == before and s.pvbu_calls == [])

# 2. Title + prices: the prices COULD be written, but the title cannot: refuse everything (no half write).
s = FakeStore(130); install(s); before = s.snapshot()
out = upd(title="New", variants=prices(130))
check("title + prices: refused, nothing written", out.startswith("Error: NOT WRITTEN") and s.snapshot() == before and not s.pvbu_calls, out[:200])

# 3. Prices alone: written in one chunk, read back, verified.
s = FakeStore(130); install(s)
out = upd(variants=prices(130))
ok = not out.startswith("Error")
res = json.loads(out) if ok else {}
check("prices alone: written and verified", ok and res.get("verified") is True and res.get("updated_variants") == 130, out[:200])
check("  ... all 130 prices changed", all(v["price"] == "12.95" for v in s.variants.values()))
check("  ... read back happened", s.reads == 1)

# 4. A REST compare_at_price of "0.00" clears the compare-at (old fallback behaviour kept).
s = FakeStore(130); install(s)
for v in s.variants.values():
    v["compareAtPrice"] = "20.00"
out = upd(variants=[{"id": 9000 + i, "price": "12.95", "compare_at_price": "0.00"} for i in range(130)])
check("compare_at_price 0.00 clears", not out.startswith("Error") and all(v["compareAtPrice"] is None for v in s.variants.values()), out[:200])

# 5. Shopify accepts but stores nothing: never success.
s = FakeStore(130, drop_writes=True); install(s)
out = upd(variants=prices(130))
check("write did not land: error, not success", out.startswith("Error: WRITE DID NOT LAND"), out[:200])

# 6. Read-back fails: UNVERIFIED, not success.
s = FakeStore(130, read_fails=True); install(s)
out = upd(variants=prices(130))
check("read-back fails: UNVERIFIED", out.startswith("Error: UNVERIFIED"), out[:200])

# 7. Shopify confirms fewer variants than sent, but all 130 landed: the read-back says so, it is a success.
s = FakeStore(130, short_confirm=True); install(s)
out = upd(variants=prices(130))
res = json.loads(out) if not out.startswith("Error") else {}
check("short confirmation, all landed: verified, chunk marked recovered", res.get("verified") is True and res.get("_recovered_chunks") == [1], out[:200])

# 7b. Fewer confirmed AND one really missing: partly written, with the count.
s = FakeStore(130, short_confirm_and_lost=True); install(s)
out = upd(variants=prices(130))
check("short confirmation, one lost: PARTIALLY WRITTEN 129 of 130", out.startswith("Error: PARTIALLY WRITTEN") and "129 of its 130" in out, out[:250])

# 8. A variant without an id / unknown key / duplicates: refused, nothing written.
s = FakeStore(130); install(s); before = s.snapshot()
out = upd(variants=prices(129) + [{"price": "1.00"}])
check("variant without id: refused, nothing written", out.startswith("Error: NOT WRITTEN") and s.snapshot() == before, out[:200])
out = upd(variants=prices(2) + [{"id": 9000, "price": "1.00"}])
check("duplicate variant: refused", out.startswith("Error: NOT WRITTEN") and "twice" in out and s.snapshot() == before, out[:200])
out = upd(variants=[{"id": 9000, "price": ""}])
check("empty price: refused", out.startswith("Error: NOT WRITTEN") and s.snapshot() == before, out[:200])

# 9. Scheduling on such a product: the status/schedule cannot be done, so nothing is.
s = FakeStore(130); install(s); before = s.snapshot()
out = upd(status="active", published_at="2099-01-01T09:00:00Z", variants=prices(130))
check("schedule + prices: refused, nothing written", out.startswith("Error: NOT WRITTEN") and "scheduled" in out and s.snapshot() == before, out[:200])

# 10. No variants at all (title only): clear error naming the limit.
s = FakeStore(130); install(s); before = s.snapshot()
out = upd(title="New")
check("title only: clear limit error", out.startswith("Error: NOT WRITTEN") and "more than 100 variants" in out and s.snapshot() == before, out[:200])

# 11. A small product still goes through REST unchanged.
s = FakeStore(20); install(s)
out = upd(title="New")
check("20 variants: REST as before", not out.startswith("Error") and s.title == "New" and not s.pvbu_calls, out[:200])

print("bulk_update_variants on a 300-variant product")

# 12. Chunking at 250 and read-back.
s = FakeStore(300); install(s)
out = run(server.shopify_bulk_update_variants(server.BulkUpdateVariantsInput(product_id=PID, variants=prices(300))))
res = json.loads(out) if not out.startswith("Error") else {}
check("300 variants: two chunks (250 + 50), verified", s.pvbu_calls == [250, 50] and res.get("verified") is True and res.get("chunks") == 2, out[:200])
check("  ... all 300 written", all(v["price"] == "12.95" for v in s.variants.values()))

# 13. The second chunk fails: says the first 250 WERE written and nothing after.
s = FakeStore(300, fail_chunk=2); install(s)
out = run(server.shopify_bulk_update_variants(server.BulkUpdateVariantsInput(product_id=PID, variants=prices(300))))
check("chunk 2 fails: PARTIALLY WRITTEN, 250 of 300 as read back", out.startswith("Error: PARTIALLY WRITTEN") and "read-back shows 250" in out and "In all 250 of 300" in out, out[:300])

# 13b. Chunk 2 times out but Shopify applied it: read back, counted as written, the run finishes verified.
s = FakeStore(300, landed_then_timeout=(2, 50)); install(s)
out = run(server.shopify_bulk_update_variants(server.BulkUpdateVariantsInput(product_id=PID, variants=prices(300))))
res = json.loads(out) if not out.startswith("Error") else {}
check("time-out after the write landed: verified, not 'NOT WRITTEN'", res.get("verified") is True and res.get("_recovered_chunks") == [2], out[:250])

# 13c. Chunk 1 times out after half of it landed: PARTIALLY WRITTEN with the count, chunk 2 never sent.
s = FakeStore(300, landed_then_timeout=(1, 100)); install(s)
out = run(server.shopify_bulk_update_variants(server.BulkUpdateVariantsInput(product_id=PID, variants=prices(300))))
check("time-out after part landed: PARTIALLY WRITTEN 100 of 250, chunk 2 not sent", out.startswith("Error: PARTIALLY WRITTEN") and "100 of its 250" in out and s.pvbu_calls == [250], out[:250])

# 13d. Chunk 1 fails and its read-back fails too: UNKNOWN, never "NOT WRITTEN".
s = FakeStore(300, fail_chunk=1, read_fails=True); install(s)
out = run(server.shopify_bulk_update_variants(server.BulkUpdateVariantsInput(product_id=PID, variants=prices(300))))
check("failure + read-back failure: UNKNOWN", out.startswith("Error: UNKNOWN"), out[:250])

# 13e. Chunk 1 is confirmed but stores nothing, chunk 2 is refused (userError): nothing landed, so NOT WRITTEN with
#      0 of 300 (the old answer was "PARTIALLY WRITTEN: chunks 1-1 (250 of 300) were written and verified").
s = FakeStore(300, drop_chunk=1, user_error_chunk=2); install(s); before = s.snapshot()
out = run(server.shopify_bulk_update_variants(server.BulkUpdateVariantsInput(product_id=PID, variants=prices(300))))
check("chunk 1 confirmed but empty + chunk 2 userError: NOT WRITTEN, 0 of 300",
      out.startswith("Error: NOT WRITTEN") and "In all 0 of 300" in out and "verified" not in out
      and s.snapshot() == before and s.reads >= 1, out[:300])

# 13f. Chunk 2 fails and the read-back of chunk 1 fails: chunk 1 is "confirmed, NOT read back", the answer UNKNOWN.
s = FakeStore(300, fail_chunk=2, read_fails=True); install(s)
out = run(server.shopify_bulk_update_variants(server.BulkUpdateVariantsInput(product_id=PID, variants=prices(300))))
check("chunk 2 fails, chunk 1 cannot be read back: UNKNOWN, 'NOT read back'",
      out.startswith("Error: UNKNOWN") and "NOT read back" in out and "PARTIALLY" not in out, out[:300])

# 13g. Chunk 1 is confirmed but stores nothing and chunk 2 goes through: the final read-back catches it.
s = FakeStore(300, drop_chunk=1); install(s)
out = run(server.shopify_bulk_update_variants(server.BulkUpdateVariantsInput(product_id=PID, variants=prices(300))))
check("chunk 1 confirmed but empty, chunk 2 fine: WRITE DID NOT LAND", out.startswith("Error: WRITE DID NOT LAND"), out[:200])

# 14. The first chunk has userErrors: NOT WRITTEN, no second chunk sent.
s = FakeStore(300, user_error_chunk=1); install(s)
out = run(server.shopify_bulk_update_variants(server.BulkUpdateVariantsInput(product_id=PID, variants=prices(300))))
check("chunk 1 userErrors: NOT WRITTEN, chunk 2 never sent", out.startswith("Error: NOT WRITTEN") and s.pvbu_calls == [250], out[:250])

# 15. An unknown key (option1) refuses the call instead of being dropped.
s = FakeStore(300); install(s); before = s.snapshot()
out = run(server.shopify_bulk_update_variants(server.BulkUpdateVariantsInput(
    product_id=PID, variants=[{"id": 9000, "price": "1.00", "option1": "XL"}])))
check("unknown key option1: refused, nothing written", out.startswith("Error: NOT WRITTEN") and "option1" in out and s.snapshot() == before and not s.pvbu_calls, out[:200])

# 16. A variant of another product (id not on this product): read-back catches it.
s = FakeStore(10); install(s)
out = run(server.shopify_bulk_update_variants(server.BulkUpdateVariantsInput(
    product_id=PID, variants=[{"id": 123456, "price": "1.00"}])))
check("foreign variant id: not success", out.startswith("Error"), out[:200])

print("bulk_edit_products")

# 17. Title on a 130-variant product: per-item NOT WRITTEN, not ok.
s = FakeStore(130); install(s); before = s.snapshot()
out = json.loads(run(server.shopify_bulk_edit_products(server.BulkEditProductsInput(
    edits=[server.BulkProductEditItem(product_id=PID, title="New", variants=prices(130))]))))
check("bulk edit title on 130 variants: failed, nothing written",
      out["failed"] == 1 and "NOT WRITTEN" in out["errors"][0]["error"] and s.snapshot() == before and not s.pvbu_calls, json.dumps(out)[:200])

# 18. An unknown variant key: refused BEFORE the scalar PUT (no half write).
s = FakeStore(20); install(s); before = s.snapshot()
out = json.loads(run(server.shopify_bulk_edit_products(server.BulkEditProductsInput(
    edits=[server.BulkProductEditItem(product_id=PID, title="New", variants=[{"id": 9000, "option1": "XL"}])]))))
check("bulk edit unknown variant key: refused before the title PUT",
      out["failed"] == 1 and s.rest_puts == [] and s.snapshot() == before, json.dumps(out)[:200])

# 19. Variants alone on 300: chunked, verified, ok.
s = FakeStore(300); install(s)
out = json.loads(run(server.shopify_bulk_edit_products(server.BulkEditProductsInput(
    edits=[server.BulkProductEditItem(product_id=PID, variants=prices(300))]))))
check("bulk edit variants alone on 300: ok, chunked", out["succeeded"] == 1 and s.pvbu_calls == [250, 50], json.dumps(out)[:200])

# 20. Write not landing in bulk edit: not ok.
s = FakeStore(300, drop_writes=True); install(s)
out = json.loads(run(server.shopify_bulk_edit_products(server.BulkEditProductsInput(
    edits=[server.BulkProductEditItem(product_id=PID, variants=prices(300))]))))
check("bulk edit write not landing: failed", out["failed"] == 1 and "DID NOT LAND" in out["errors"][0]["error"], json.dumps(out)[:200])

print("get_product")

# 21. 130 variants: REST shows 100, the answer says it is cut off.
s = FakeStore(130); install(s)
out = json.loads(run(server.shopify_get_product(server.GetProductInput(product_id=PID))))
check("get_product 130: truncated flag + total", out.get("_variants_truncated") is True and out.get("_variants_total") == 130, json.dumps(out)[:200])

# 22. Count unreadable: "unknown", never silently complete.
s = FakeStore(130, count_fails=True); install(s)
out = json.loads(run(server.shopify_get_product(server.GetProductInput(product_id=PID))))
check("get_product count fails: unknown", out.get("_variants_truncated") == "unknown")

# 23. Exactly 100: not truncated.
s = FakeStore(100); install(s)
out = json.loads(run(server.shopify_get_product(server.GetProductInput(product_id=PID))))
check("get_product exactly 100: not flagged", "_variants_truncated" not in out, json.dumps(out)[:200])

print()
print(f"{len(fouten)} failures" if fouten else "all probes passed")
sys.exit(1 if fouten else 0)
