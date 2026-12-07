"""Probes for products with more than 100 variants, round 4 (7-12-2026).

Push 35 on a 150-variant product: every REST read (get_product, the app catalog, a CSV built from REST) showed 100
variants, so the plan covered 100 of 150, and the connector refused the whole push because it could only write six
variant fields on such a product. The rules now:
  - a read gives ALL variants (GraphQL, paginated), cross-checked against REST's first 100; when that cannot be
    done, the read says it is cut off;
  - title, body, vendor, type, tags and SEO go through productUpdate; option names and option VALUE renames through
    productOptionUpdate; variant fields and image links (mediaId) through productVariantsBulkUpdate;
  - everything is checked against a full read BEFORE anything is sent: what cannot be written refuses the whole call;
  - each step is read back before the next; a failed step stops the run and the answer says, from read-backs, what
    landed and what did not.

Nothing here talks to Shopify: _request and _graphql are replaced by an in-memory store.
Run: SHOPIFY_STORE=teststore python tests_big_product.py
"""
import asyncio
import copy
import json
import os
import sys

os.environ.setdefault("SHOPIFY_STORE", "teststore")
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

import httpx  # noqa: E402
import server  # noqa: E402

PID = 15577740968253
PGID = f"gid://shopify/Product/{PID}"
COLORS = ["Black", "Beige", "Blue", "Dark Blue", "Red", "Brown", "Khaki", "White", "Pink", "Yellow"]
SIZES = ["6", "7", "7.5", "8", "8.5", "9", "9.5", "10.5", "11", "11.5", "12", "12.5", "13", "13.5", "14"]
fouten = []


def check(naam, ok, extra=""):
    print(("  OK   " if ok else "  FOUT ") + naam + (f"  [{extra}]" if (extra and not ok) else ""))
    if not ok:
        fouten.append(naam)


def vid(i):
    return 68329991536957 + i


def img(j):
    return 67818590896445 + j


def media(j):
    return f"gid://shopify/MediaImage/{40000000000 + j}"


def url(j):
    return f"https://cdn.shopify.com/s/files/1/0994/files/shoe-{j}.jpg"


class BigStore:
    """One product: len(colors) x 15 sizes variants, one image per colour. Faults are named in self.f."""

    def __init__(self, colors=COLORS, **faults):
        self.f = faults
        self.p = {"title": "Meya | Orthopedic High-Top Sneakers", "descriptionHtml": "<p>Old</p>", "vendor": "V",
                  "productType": "Sneakers", "tags": ["old"], "seo": {"title": None, "description": None}}
        self.options = [
            {"id": "gid://shopify/ProductOption/18079176753469", "name": "Color", "position": 1,
             "values": [{"id": f"gid://shopify/ProductOptionValue/{100 + k}", "name": c} for k, c in enumerate(colors)]},
            {"id": "gid://shopify/ProductOption/18079176786237", "name": "Size", "position": 2,
             "values": [{"id": f"gid://shopify/ProductOptionValue/{900 + k}", "name": s} for k, s in enumerate(SIZES)]},
        ]
        # Each media IS one REST image ("rest"), with one file URL. What the API shows of that link is a fault switch:
        #   media_image_source: a media's image id is an ImageSource id, not the REST image id
        #   variant_no_image:   a variant shows no image id;  variant_no_media: a variant shows no media
        #   rest_url_swap:      REST gives images 0 and 1 each other's file (two proofs disagree)
        #   images_fail:        the REST images list cannot be read
        self.media = [{"id": media(j), "rest": img(j), "url": url(j)} for j in range(len(colors) + 3)]
        self.variants = []
        for k, c in enumerate(colors):
            for z, s in enumerate(SIZES):
                i = k * 15 + z
                self.variants.append({"id": f"gid://shopify/ProductVariant/{vid(i)}", "price": "69.95",
                                      "compareAtPrice": None, "sku": f"SKU{i}", "barcode": None, "taxable": True,
                                      "inventoryPolicy": "DENY", "inventoryQuantity": 5, "position": i + 1,
                                      "o": [c, s], "mediaId": media(k)})
        self.calls = []
        self.reads = 0

    # ---- helpers
    def snap(self):
        return copy.deepcopy((self.p, self.options, self.variants))

    def opt_names(self, pos):
        return [v["name"] for v in self.options[pos]["values"]]

    def vnode(self, v):
        return {"id": v["id"], "title": " / ".join(v["o"]), "price": v["price"], "compareAtPrice": v["compareAtPrice"],
                "sku": v["sku"], "barcode": v["barcode"], "taxable": v["taxable"], "inventoryPolicy": v["inventoryPolicy"],
                "inventoryQuantity": v["inventoryQuantity"], "position": v["position"], "product": {"id": PGID},
                "selectedOptions": [{"name": self.options[k]["name"], "value": val} for k, val in enumerate(v["o"])],
                "media": {"nodes": [{"id": v["mediaId"]}] if v["mediaId"] and not self.f.get("variant_no_media") else []},
                "image": ({"id": f"gid://shopify/ProductImage/{self.rest_of(v['mediaId'])}"}
                          if v["mediaId"] and not self.f.get("variant_no_image") else None)}

    def rest_of(self, mid):
        return next((m["rest"] for m in self.media if m["id"] == mid), None)

    def media_node(self, m):
        iid = (f"gid://shopify/ImageSource/{m['rest'] + 7}" if self.f.get("media_image_source")
               else f"gid://shopify/ProductImage/{m['rest']}")
        return {"id": m["id"], "image": {"id": iid, "url": m["url"] + "?v=1733"}}

    def rest_images(self):
        out = []
        for j, m in enumerate(self.media):
            src = self.media[1 - j]["url"] if (j in (0, 1) and self.f.get("rest_url_swap")) else m["url"]
            out.append({"id": m["rest"], "product_id": PID, "src": src + "?v=1734", "position": j + 1})
        return out

    def by_gid(self, g):
        return next((v for v in self.variants if v["id"] == g), None)

    # ---- REST
    async def request(self, method, path, params=None, body=None, _retried=False):
        if method == "GET" and path == f"products/{PID}.json":
            if self.f.get("rest_fails"):
                raise RuntimeError("REST down")
            imgmap = {m["id"]: m["rest"] for m in self.media}
            vs = []
            for v in self.variants[:100]:
                vs.append({"id": int(v["id"].rsplit("/", 1)[-1]), "product_id": PID, "title": " / ".join(v["o"]),
                           "price": self.f.get("rest_price", v["price"]), "sku": v["sku"],
                           "option1": v["o"][0], "option2": v["o"][1], "option3": None,
                           "image_id": imgmap.get(v["mediaId"]), "position": v["position"],
                           "inventory_item_id": 7000 + v["position"], "inventory_management": None,
                           "requires_shipping": True, "weight_unit": "kg", "old_inventory_quantity": 5})
            return {"product": {"id": PID, "title": self.p["title"], "variants": vs, "images": self.rest_images(),
                                "options": [{"id": int(o["id"].rsplit("/", 1)[-1]), "name": o["name"],
                                             "values": self.opt_names(k)} for k, o in enumerate(self.options)]}}
        if method == "GET" and path == f"products/{PID}/images.json":
            self.calls.append("REST images")
            if self.f.get("images_fail"):
                raise RuntimeError("REST images down")
            return {"images": self.rest_images()}
        if method == "GET" and path == "products.json":
            r = await self.request("GET", f"products/{PID}.json")
            return {"products": [r["product"]]}
        if method == "PUT" and path == f"products/{PID}.json":
            self.calls.append("REST PUT")
            req = httpx.Request("PUT", "https://teststore.myshopify.com/admin/api/2024-10/products.json")
            resp = httpx.Response(422, request=req, json={"errors": {"base": [
                "The product has more than 100 variants. Use the GraphQL API (2024-04 or later) to update it."]}})
            raise httpx.HTTPStatusError("422", request=req, response=resp)
        raise AssertionError(f"unexpected REST {method} {path}")

    # ---- GraphQL
    async def graphql(self, query, variables=None, _retried=False):
        variables = variables or {}
        if "query optionGuard" in query:
            return {"product": {"variantsCount": {"count": len(self.variants)},
                                "options": [{"id": o["id"], "name": o["name"], "position": o["position"]}
                                            for o in self.options]}}
        if "query variantGuard" in query:
            start = int(variables.get("after") or 0)
            page = self.variants[start:start + 250]
            more = start + 250 < len(self.variants)
            return {"product": {"variantsCount": {"count": len(self.variants)},
                                "variants": {"pageInfo": {"hasNextPage": more, "endCursor": str(start + 250) if more else None},
                                             "nodes": [{"id": v["id"], "inventoryPolicy": "DENY",
                                                        "inventoryItem": {"tracked": False}} for v in page]}}}
        if "query productFull" in query or "query productVariantsPage" in query:
            self.reads += 1
            if self.f.get("read_fails") or (self.f.get("read_fails_after") is not None and self.reads > self.f["read_fails_after"]):
                raise RuntimeError("read timeout")
            after = variables.get("after")
            start = int(after) if after else 0
            page = self.variants[start:start + 250]
            more = start + 250 < len(self.variants)
            vconn = {"pageInfo": {"hasNextPage": more, "endCursor": str(start + 250) if more else None},
                     "nodes": [self.vnode(v) for v in page]}
            if "query productVariantsPage" in query:
                return {"product": {"variants": vconn}}
            return {"product": {"id": PGID, **copy.deepcopy(self.p), "variantsCount": {"count": len(self.variants)},
                                "options": [{"id": o["id"], "name": o["name"], "position": o["position"],
                                             "optionValues": copy.deepcopy(o["values"])} for o in self.options],
                                "media": {"pageInfo": {"hasNextPage": False},
                                          "nodes": [self.media_node(m) for m in self.media]},
                                "variants": vconn}}
        if "variantsCount" in query and "product(id" in query:
            return {"product": {"variantsCount": {"count": len(self.variants)}}}
        if "productsVariantsCount" in query:
            if self.f.get("count_fails"):
                raise RuntimeError("no")
            return {"nodes": [{"id": i, "variantsCount": {"count": len(self.variants)}} for i in variables["ids"]]}
        if "mutation productUpdate" in query:
            self.calls.append("productUpdate")
            if self.f.get("product_user_error"):
                return {"productUpdate": {"product": None, "userErrors": [{"field": ["title"], "message": "bad"}]}}
            inp = variables["product"]  # ProductUpdateInput (API 2024-10 and later)
            if not self.f.get("drop_product_update"):
                for k in ("title", "descriptionHtml", "vendor", "productType", "tags"):
                    if k in inp:
                        self.p[k] = inp[k]
                if "seo" in inp:
                    self.p["seo"] = {**self.p["seo"], **inp["seo"]}
            if self.f.get("product_timeout_after_write"):
                raise httpx.ReadTimeout("timed out")
            return {"productUpdate": {"product": {"id": PGID}, "userErrors": []}}
        if "mutation productOptionUpdate" in query:
            self.calls.append("productOptionUpdate")
            if self.f.get("option_user_error"):
                return {"productOptionUpdate": {"product": None, "userErrors": [{"field": ["option"], "message": "no"}]}}
            o = next(x for x in self.options if x["id"] == variables["option"]["id"])
            k = self.options.index(o)
            if "name" in variables["option"]:
                o["name"] = variables["option"]["name"]
            for upd in variables.get("optionValuesToUpdate") or []:
                val = next(x for x in o["values"] if x["id"] == upd["id"])
                old = val["name"]
                val["name"] = upd["name"]
                for v in self.variants:
                    if v["o"][k] == old:
                        v["o"][k] = upd["name"]
            return {"productOptionUpdate": {"product": {"id": PGID}, "userErrors": []}}
        if "productVariantsBulkUpdate" in query:
            self.calls.append(f"pvbu {len(variables['variants'])}")
            if self.f.get("pvbu_user_error"):
                return {"productVariantsBulkUpdate": {"productVariants": None, "userErrors": [{"field": ["x"], "message": "bad"}]}}
            done = []
            for e in variables["variants"]:
                v = self.by_gid(e["id"])
                if v is None:
                    continue
                for k, val in e.items():
                    if k != "id" and not (k == "mediaId" and self.f.get("drop_media")):
                        v[k] = val
                done.append({"id": e["id"]})
            return {"productVariantsBulkUpdate": {"productVariants": done, "userErrors": []}}
        if "variantsReadBack" in query:
            out = []
            for g in variables["ids"]:
                v = self.by_gid(g)
                out.append(self.vnode(v) if v else None)
            return {"nodes": out}
        raise AssertionError(f"unexpected GraphQL {query[:80]}")


def writes(s):
    """The calls that change something (reads of the images list left out)."""
    return [c for c in s.calls if c != "REST images"]


def install(s):
    server._request = s.request
    server._graphql = s.graphql


def run(c):
    return asyncio.run(c)


def upd(**kw):
    return run(server.shopify_update_product(server.UpdateProductInput(product_id=PID, **kw)))


def full(store, entries):
    """The COMPLETE variant list update_product needs: the given entries, and every other variant by id only."""
    have = {int(e["id"]) for e in entries if e.get("id")}
    return list(entries) + [{"id": int(v["id"].rsplit("/", 1)[-1])} for v in store.variants
                            if int(v["id"].rsplit("/", 1)[-1]) not in have]


def harlow_variants(store, n=100, rename=None, image=True):
    """The plan's variant list: the first n variants, option1/option2 as now (or renamed), image_id as now."""
    imgmap = {m["id"]: m["rest"] for m in store.media}
    out = []
    for v in store.variants[:n]:
        c = v["o"][0]
        e = {"id": int(v["id"].rsplit("/", 1)[-1]), "option1": (rename or {}).get(c, c), "option2": v["o"][1]}
        if image:
            e["image_id"] = imgmap[v["mediaId"]]
        out.append(e)
    return out


def ok_json(out):
    if out.startswith("Error"):
        return {}
    try:
        return json.loads(out)
    except Exception:
        return {}


print("reads: all variants, never a silent 100")

# R1. get_product on 150 variants: all 150, cross-checked against REST's first 100.
s = BigStore(); install(s)
out = json.loads(run(server.shopify_get_product(server.GetProductInput(product_id=PID))))
check("get_product 150: 150 variants listed", len(out.get("variants", [])) == 150, str(len(out.get("variants", []))))
check("  ... total 150, not truncated, source GraphQL", out.get("_variants_total") == 150 and out.get("_variants_truncated") is False
      and "graphql" in str(out.get("_variants_source", "")).lower(), json.dumps({k: v for k, v in out.items() if k.startswith("_")})[:300])
last = out["variants"][-1] if out.get("variants") else {}
check("  ... the 150th has its option values and image", last.get("option1") == "Yellow" and last.get("option2") == "14"
      and last.get("image_id") == img(9), json.dumps(last)[:200])
check("  ... the first 100 equal REST's", [v["id"] for v in out["variants"][:100]] == [vid(i) for i in range(100)])

# R2. The GraphQL read fails: the REST 100 with the truncation flag, never presented as complete.
s = BigStore(read_fails=True); install(s)
out = json.loads(run(server.shopify_get_product(server.GetProductInput(product_id=PID))))
check("GraphQL read fails: 100 listed, flagged truncated (150)", len(out["variants"]) == 100 and out.get("_variants_truncated") is True
      and out.get("_variants_total") == 150 and "Do not plan a write" in out.get("_variants_note", ""), json.dumps({k: v for k, v in out.items() if k.startswith("_")})[:300])

# R3. GraphQL and REST disagree on a variant: not handed over as the full list.
s = BigStore(rest_price="70.00"); install(s)
out = json.loads(run(server.shopify_get_product(server.GetProductInput(product_id=PID))))
check("REST and GraphQL disagree: REST 100 kept, flagged, cross-check named", len(out["variants"]) == 100
      and out.get("_variants_truncated") is True and "cross-check" in out.get("_variants_note", ""), json.dumps({k: v for k, v in out.items() if k.startswith("_")})[:300])

# R4. list_products flags a product with more variants than listed.
s = BigStore(); install(s)
out = json.loads(run(server.shopify_list_products(server.ListProductsInput())))
p0 = out["products"][0]
check("list_products: 150-variant product flagged with its total", p0.get("_variants_truncated") is True and p0.get("_variants_total") == 150, json.dumps({k: v for k, v in p0.items() if k.startswith("_")}))
s = BigStore(count_fails=True); install(s)
out = json.loads(run(server.shopify_list_products(server.ListProductsInput())))
check("list_products: count unreadable -> 'unknown'", out["products"][0].get("_variants_truncated") == "unknown")

print("writes on a 150-variant product")

# W1. Title + body + SEO: productUpdate, read back, verified; nothing else sent.
s = BigStore(); install(s)
out = upd(title="Women's Lace Up Sneakers with Strap", body_html="<h3>New</h3>",
          metafields_global_title_tag="SEO T", metafields_global_description_tag="SEO D")
res = ok_json(out)
check("title/body/SEO: written via productUpdate and verified", res.get("verified") is True and s.p["title"] == "Women's Lace Up Sneakers with Strap"
      and s.p["descriptionHtml"] == "<h3>New</h3>" and s.p["seo"] == {"title": "SEO T", "description": "SEO D"}, out[:300])
check("  ... calls: the refused REST PUT, one productUpdate, nothing else", writes(s) == ["REST PUT", "productUpdate"], str(s.calls))

# W2. productUpdate says ok but stores nothing: never success, nothing after it.
s = BigStore(drop_product_update=True); install(s)
out = upd(title="New", variants=full(s, [{"id": vid(0), "price": "1.00"}]))
check("productUpdate stores nothing: WRITE DID NOT LAND / NOT WRITTEN, variants not sent",
      out.startswith("Error: NOT WRITTEN") and "title" in out and not any(c.startswith("pvbu") for c in s.calls), out[:300])

# W3. productUpdate times out after landing: read back, counted as written.
s = BigStore(product_timeout_after_write=True); install(s)
out = upd(title="New")
check("productUpdate time-out after landing: verified", ok_json(out).get("verified") is True and s.p["title"] == "New", out[:300])

# W4. productUpdate fails and the read-back fails too: UNKNOWN.
s = BigStore(product_timeout_after_write=True, read_fails_after=1); install(s)
out = upd(title="New")
check("productUpdate fails + read-back fails: UNKNOWN", out.startswith("Error: UNKNOWN"), out[:300])

# W5. Khaki -> Taupe on the 100 variants the plan saw (the other 50 sent by id only): the 5 Khaki variants that are
#     not renamed in the call make it refused, unless rename_whole_value; then all 15, and the answer says 5.
s = BigStore(); install(s); before = s.snap()
out = upd(variants=full(s, harlow_variants(s, rename={"Khaki": "Taupe"})))
check("rename where 5 of 15 Khaki variants are not in the call: NOT WRITTEN without rename_whole_value",
      out.startswith("Error: NOT WRITTEN") and "rename_whole_value" in out and "10 of them" in out and s.snap() == before, out[:400])
out = upd(variants=full(s, harlow_variants(s, rename={"Khaki": "Taupe"})), rename_whole_value=True)
res = ok_json(out)
check("value rename Khaki -> Taupe: verified", res.get("verified") is True and "Taupe" in s.opt_names(0) and "Khaki" not in s.opt_names(0), out[:300])
check("  ... all 15 Khaki variants are Taupe", sum(1 for v in s.variants if v["o"][0] == "Taupe") == 15)
check("  ... the answer says 5 renamed variants were not in the call", "5" in json.dumps(res.get("option_values", "")), json.dumps(res)[:300])
check("  ... no variant write for unchanged values/images", not any(c.startswith("pvbu") for c in s.calls), str(s.calls))

# W6. One Black variant moved to Red (an existing value): not a rename, refused, nothing written.
s = BigStore(); install(s); before = s.snap()
vs = harlow_variants(s, n=150); vs[0]["option1"] = "Red"
out = upd(title="New", variants=vs)
check("one variant to an existing value: refused, nothing written", out.startswith("Error: NOT WRITTEN") and s.snap() == before
      and writes(s) == [], out[:300])

# W7. Two Khaki variants disagree (one Taupe, one Khaki): refused.
s = BigStore(); install(s); before = s.snap()
vs = harlow_variants(s, n=150, rename={"Khaki": "Taupe"}); vs[90]["option1"] = "Khaki"
out = upd(variants=vs)
check("listed variants of one value disagree: refused, nothing written", out.startswith("Error: NOT WRITTEN") and s.snap() == before, out[:300])

# W8. Two values renamed into one new value: a merge, refused.
s = BigStore(); install(s); before = s.snap()
out = upd(variants=harlow_variants(s, n=150, rename={"Blue": "Navy", "Dark Blue": "Navy"}))
check("two values into one: refused, nothing written", out.startswith("Error: NOT WRITTEN") and s.snap() == before, out[:300])

# W9. Image links: a variant moved to another colour's image, written as mediaId and read back.
s = BigStore(); install(s)
vs = [{"id": vid(0), "image_id": img(10)}, {"id": vid(1), "image_id": img(10)}]
out = upd(variants=full(s, vs))
check("image_id -> mediaId written and verified", ok_json(out).get("verified") is True and s.variants[0]["mediaId"] == media(10)
      and s.variants[1]["mediaId"] == media(10), out[:300])

# W10. An image_id that is not on the product: refused, nothing written.
s = BigStore(); install(s); before = s.snap()
out = upd(title="New", variants=full(s, [{"id": vid(0), "image_id": 123}]))
check("unknown image_id: refused, nothing written", out.startswith("Error: NOT WRITTEN") and "123" in out and s.snap() == before, out[:300])

# W11. Shopify accepts the mediaId but does not link it: never success.
s = BigStore(drop_media=True); install(s)
out = upd(variants=full(s, [{"id": vid(0), "image_id": img(10)}]))
check("media link not stored: WRITE DID NOT LAND", out.startswith("Error: WRITE DID NOT LAND"), out[:300])

# W12. The push-35 shape as planned (100 of the 150 variants): refused, nothing written, the 50 named.
s = BigStore(); install(s); before = s.snap()
P35 = dict(title="Women's Lace Up Sneakers with Strap", body_html="<h3>x</h3>",
           metafields_global_title_tag="T", metafields_global_description_tag="D",
           options=[{"id": 18079176753469, "name": "Color"}, {"id": 18079176786237, "name": "Size"}])
out = upd(**P35, variants=harlow_variants(s, rename={"Khaki": "Taupe"}))
check("push-35 as planned (100 of 150): NOT WRITTEN, nothing written, no call", out.startswith("Error: NOT WRITTEN")
      and str(vid(100)) in out and "(+20 more)" in out and "leaves out 50" in out and s.snap() == before and writes(s) == [], out[:300])
# W12b. The same push with all 150 variants: verified, only what changed sent, no REST PUT.
out = upd(**P35, variants=harlow_variants(s, n=150, rename={"Khaki": "Taupe"}))
res = ok_json(out)
check("push-35 with all 150: verified, title + rename written, only what changed sent", res.get("verified") is True
      and s.p["title"].startswith("Women's") and "Taupe" in s.opt_names(0)
      and writes(s) == ["productUpdate", "productOptionUpdate"], out[:300] + " " + str(s.calls))

# W13. status / handle / images still cannot be written on such a product: refused before anything.
s = BigStore(); install(s); before = s.snap()
out = upd(title="New", handle="new-handle")
check("handle on a 150-variant product: refused, nothing written", out.startswith("Error: NOT WRITTEN") and "handle" in out and s.snap() == before, out[:300])

# W14. productUpdate lands, the option rename is refused: PARTIALLY WRITTEN with what landed, variants never sent.
s = BigStore(option_user_error=True); install(s)
vs = harlow_variants(s, n=150, rename={"Khaki": "Taupe"}); vs[149]["price"] = "1.00"
out = upd(title="New", variants=vs)
check("rename refused after productUpdate: PARTIALLY WRITTEN, title read back, variants not sent",
      out.startswith("Error: PARTIALLY WRITTEN") and "title" in out and "Khaki" in out and s.p["title"] == "New"
      and not any(c.startswith("pvbu") for c in s.calls), out[:400])

# W15. A variant id that is not on the product: refused, nothing written.
s = BigStore(); install(s); before = s.snap()
out = upd(title="New", variants=[{"id": 999, "option1": "Black"}])
check("foreign variant: refused, nothing written", out.startswith("Error: NOT WRITTEN") and "999" in out and s.snap() == before, out[:300])

# W16. Nothing differs from what the product already has: no mutation at all, verified.
s = BigStore(); install(s)
out = upd(title=s.p["title"], variants=harlow_variants(s, n=150))
check("nothing to change: no mutation, verified", ok_json(out).get("verified") is True and writes(s) == [], out[:300] + str(s.calls))

# W17. Option NAME rename: productOptionUpdate, read back.
s = BigStore(); install(s)
out = upd(options=[{"id": 18079176753469, "name": "Colour"}])
check("option name Color -> Colour: verified", ok_json(out).get("verified") is True and s.options[0]["name"] == "Colour", out[:300])

# W18. An option entry with values or without an id (a replace-all): refused.
s = BigStore(); install(s); before = s.snap()
out = upd(options=[{"name": "Colour"}])
check("option without id: refused, nothing written", out.startswith("Error: NOT WRITTEN") and s.snap() == before, out[:300])

# W19. bulk_edit_products: title on a 150-variant product goes through GraphQL too.
s = BigStore(); install(s)
out = json.loads(run(server.shopify_bulk_edit_products(server.BulkEditProductsInput(
    edits=[server.BulkProductEditItem(product_id=PID, title="New")]))))
check("bulk edit title on 150 variants: ok, read back", out["succeeded"] == 1 and s.p["title"] == "New", json.dumps(out)[:300])

# W20. A price and a rename together: rename first, then the price, both read back.
s = BigStore(); install(s)
vs = harlow_variants(s, n=150, rename={"Khaki": "Taupe"}, image=False)
vs[0]["price"] = "59.95"
out = upd(variants=vs)
check("rename + price: both verified", ok_json(out).get("verified") is True and s.variants[0]["price"] == "59.95" and "Taupe" in s.opt_names(0), out[:300])

print("the image map: built from proofs only (the live read of 7-12-2026 showed no image where REST has one)")


def full_read(**faults):
    s = BigStore(**faults); install(s)
    return s, json.loads(run(server.shopify_get_product(server.GetProductInput(product_id=PID))))


# I1. A media's image id is an ImageSource id, not the REST image id: the variant's own image id and the file URL
#     still prove it; the full read passes the cross-check and a write by image_id maps to the right media.
s, out = full_read(media_image_source=True)
check("media image id is an ImageSource: full read cross-checked, 150 listed", out.get("_variants_truncated") is False
      and len(out["variants"]) == 150 and out["variants"][-1].get("image_id") == img(9), json.dumps({k: v for k, v in out.items() if k.startswith("_")})[:300])
s = BigStore(media_image_source=True); install(s)
o2 = upd(variants=full(s, [{"id": vid(0), "image_id": img(10)}]))
check("  ... image_id -> mediaId through the URL proof, verified", ok_json(o2).get("verified") is True and s.variants[0]["mediaId"] == media(10), o2[:300])

# I2. Variants show no image id (only media): the image comes from the proven media map.
s, out = full_read(variant_no_image=True)
check("variant shows no image id: image from the media map, cross-check passes", out.get("_variants_truncated") is False
      and out["variants"][0].get("image_id") == img(0), json.dumps({k: v for k, v in out.items() if k.startswith("_")})[:300])

# I3. Variants show no media (only an image id): the read is right; a write to the SAME image sends nothing.
s, out = full_read(variant_no_media=True)
check("variant shows no media: image from its own image id, cross-check passes", out.get("_variants_truncated") is False
      and out["variants"][5].get("image_id") == img(0), json.dumps({k: v for k, v in out.items() if k.startswith("_")})[:300])
s = BigStore(variant_no_media=True); install(s)
o3 = upd(variants=full(s, [{"id": vid(0), "image_id": img(0)}]))
check("  ... same image again: no write, verified", ok_json(o3).get("verified") is True and writes(s) == [], o3[:300] + str(s.calls))

# I4. No image or media proof at all (ImageSource ids, no variant image, images list unreadable): the read is flagged,
#     never handed over as complete, and the note says what GraphQL showed; a write by image_id is refused.
s, out = full_read(media_image_source=True, variant_no_image=True, images_fail=True)
check("no proof at all (images list given by get_product): still mapped by URL", out.get("_variants_truncated") is False, json.dumps({k: v for k, v in out.items() if k.startswith("_")})[:300])
s = BigStore(media_image_source=True, variant_no_image=True, images_fail=True); install(s)
before = s.snap()
o4 = upd(title="New", variants=full(s, [{"id": vid(0), "image_id": img(10)}]))
check("  ... write planner without the images list: image_id refused, nothing written", o4.startswith("Error: NOT WRITTEN")
      and "not an image of this product" in o4 and s.snap() == before and writes(s) == [], o4[:300])


class NoImagesStore(BigStore):
    async def request(self, method, path, params=None, body=None, _retried=False):
        r = await super().request(method, path, params, body, _retried)
        if method == "GET" and path == f"products/{PID}.json":
            r["product"]["images"] = []
        return r


s = NoImagesStore(media_image_source=True, variant_no_image=True); install(s)
out = json.loads(run(server.shopify_get_product(server.GetProductInput(product_id=PID))))
check("no proof at all: flagged, note says what GraphQL showed", out.get("_variants_truncated") is True
      and "showed an image id on 0" in out.get("_variants_note", "") and "0 of 13 media mapped" in out.get("_variants_note", ""),
      out.get("_variants_note", "")[:400])

# I5. Two proofs disagree (REST says image 0 is the file of image 1): those ids leave the map; a write that needs
#     them is refused; the read still checks every variant against REST.
s = BigStore(rest_url_swap=True); install(s)
before = s.snap()
o5 = upd(variants=full(s, [{"id": vid(20), "image_id": img(0)}]))
check("conflicting proofs: image_id of the conflict refused, nothing written", o5.startswith("Error: NOT WRITTEN")
      and s.snap() == before, o5[:300])
o6 = upd(variants=full(s, [{"id": vid(0), "image_id": img(5)}]))
check("  ... an image outside the conflict still writes and verifies", ok_json(o6).get("verified") is True and s.variants[0]["mediaId"] == media(5), o6[:300])

# I6. No media proven at all, but each variant shows its own image id (the shape a live store may have): the push-35
#     plan, which repeats every current image_id, needs no media and is written; changing an image is refused.
F6 = dict(media_image_source=True, variant_no_media=True, images_fail=True)
s = BigStore(**F6); install(s)
o7 = upd(title="Women's Lace Up Sneakers with Strap", variants=harlow_variants(s, n=150, rename={"Khaki": "Taupe"}))
j7 = ok_json(o7)
check("no media proven: push-35 shape (same images) written and verified, no image write", j7.get("verified") is True
      and s.opt_names(0).count("Taupe") == 1 and not any(c.startswith("pvbu") for c in s.calls), o7[:300] + str(s.calls))
s = BigStore(**F6); install(s)
before = s.snap()
o8 = upd(variants=full(s, [{"id": vid(0), "image_id": img(10)}]))
check("  ... a changed image with no proven media: refused, nothing written", o8.startswith("Error: NOT WRITTEN")
      and "media is proven" in o8 and s.snap() == before, o8[:300])
s, out = full_read()
check("get_product says how many media are proven", "13 of 13 media proven" in out.get("_variants_source", ""), out.get("_variants_source", ""))

print("round 5: partial renames, loose read-back, REST's own records")

# P1. 5 Pink variants sent with "Rose" (the other 10 Pink by id only): refused; with rename_whole_value all 15, and
#     the answer says 10 were not in the call.
s = BigStore(); install(s); before = s.snap()
pink = [{"id": int(v["id"].rsplit("/", 1)[-1]), "option1": "Rose"} for v in s.variants if v["o"][0] == "Pink"][:5]
out = upd(variants=full(s, pink))
check("5 of 15 Pink -> Rose: NOT WRITTEN, nothing written", out.startswith("Error: NOT WRITTEN") and "only 5" in out
      and s.snap() == before, out[:400])
out = upd(variants=full(s, pink), rename_whole_value=True)
check("  ... with rename_whole_value: all 15 Rose, the answer says 10 not in the call", ok_json(out).get("verified") is True
      and sum(1 for v in s.variants if v["o"][0] == "Rose") == 15 and "10 of them" in out, out[:400])
# ... and through bulk_edit_products too.
s = BigStore(); install(s); before = s.snap()
r = json.loads(run(server.shopify_bulk_edit_products(server.BulkEditProductsInput(
    edits=[server.BulkProductEditItem(product_id=PID, title="New", variants=pink)]))))
check("  ... bulk_edit: refused the same way, nothing written", r["failed"] == 1 and s.snap() == before, json.dumps(r)[:300])


class NormStore(BigStore):
    """Stores what Shopify stores: <br/> as <br>, tags one per case-insensitive name, values trimmed."""
    async def graphql(self, query, variables=None, _retried=False):
        if "mutation productUpdate" in query:
            inp = dict(variables["product"])
            if "descriptionHtml" in inp:
                inp["descriptionHtml"] = inp["descriptionHtml"].replace("<br/>", "<br>").replace("<BR />", "<br>")
            if "tags" in inp:
                seen, tags = set(), []
                for t in inp["tags"]:
                    if t.lower() not in seen:
                        seen.add(t.lower()); tags.append(t)
                inp["tags"] = tags
            variables = {**variables, "product": inp}
        if "productOptionUpdate" in query:
            variables = {**variables, "optionValuesToUpdate": [{**x, "name": x["name"].strip()}
                                                                for x in variables.get("optionValuesToUpdate") or []]}
        return await super().graphql(query, variables, _retried)


# P2. <br/> in the body, tags "sale, Sale", a trailing space in a rename: written, never "NOT WRITTEN".
s = NormStore(); install(s)
out = upd(title="New", body_html="<p>a<br/>b</p>", tags="sale, Sale, new",
          variants=harlow_variants(s, n=150, rename={"Khaki": "Taupe "}))
res = ok_json(out)
check("<br/>, tags 'sale, Sale', 'Taupe ': written and verified", res.get("verified") is True and "Taupe" in s.opt_names(0)
      and s.p["descriptionHtml"] == "<p>a<br>b</p>", out[:400])
check("  ... tags sent once each", sorted(t.lower() for t in s.p["tags"]) == ["new", "sale"], str(s.p["tags"]))


class HalfStore(BigStore):
    """productUpdate stores the title but not the vendor."""
    async def graphql(self, query, variables=None, _retried=False):
        if "mutation productUpdate" in query:
            inp = {k: v for k, v in variables["product"].items() if k != "vendor"}
            variables = {**variables, "product": inp}
        return await super().graphql(query, variables, _retried)


# P3. One field lands, one does not: PARTIALLY WRITTEN naming both.
s = HalfStore(); install(s)
out = upd(title="Landed", vendor="Lost")
check("title landed, vendor not: PARTIALLY WRITTEN, both named", out.startswith("Error: PARTIALLY WRITTEN") and "title" in out
      and "vendor" in out and s.p["title"] == "Landed", out[:400])

# P4. get_product keeps REST's records for the first 100 (all their fields), GraphQL's for 101-150.
s, out = full_read()
check("get_product: first 100 are REST's records, 150 in all", len(out["variants"]) == 150
      and all("inventory_item_id" in v for v in out["variants"][:100]) and out["variants"][120]["id"] == vid(120),
      json.dumps(out["variants"][0])[:200])
check("  ... the note says which fields 101-150 lack", "inventory_item_id" in out.get("_variants_note", ""), out.get("_variants_note", ""))

print()
print(f"{len(fouten)} failures" if fouten else "all probes passed")
sys.exit(1 if fouten else 0)
