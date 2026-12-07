"""Probes: shopify_delete_product_image deletes ONE image, only when proven safe (round 8, 7-12-2026).

Rule: the image must be on the product (REST images.json); the variants linked to it are read from REST AND GraphQL
(every variant, also past REST's 100); linked variants refuse the delete unless unlink_variants is true; a read that
fails refuses. dry_run only reports. One REST DELETE of that image, never an image list. Afterwards the images are
read back: the image gone, one fewer, every other image unchanged (id, src, position order). A delete Shopify refuses
is NOT DELETED; a timeout or 5xx is answered from the read-back.

Run: SHOPIFY_STORE=teststore python tests_delete_image.py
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

PID = 555
fouten = []


def check(naam, ok, extra=""):
    print(("  OK   " if ok else "  FOUT ") + naam + (f"  [{extra}]" if (extra and not ok) else ""))
    if not ok:
        fouten.append(naam)


def _http_err(code):
    req = httpx.Request("DELETE", "https://teststore.myshopify.com/admin/api/2024-10/x.json")
    return httpx.HTTPStatusError(str(code), request=req, response=httpx.Response(code, request=req, json={"errors": "no"}))


class Store:
    """A product with 4 images (ids 701-704) and n variants. links: {variant_id: image_id}. Faults: images_read_fails,
    links_read_fails, rest_hides_link (REST's variant_ids miss a link GraphQL shows: a variant past REST's 100),
    delete_status (Shopify refuses), delete_timeout ("after": lands then times out; "before": does not land),
    delete_also (Shopify also drops this other image), readback_fails, reorder_after (the other images come back in a
    different order)."""

    def __init__(self, n=5, links=None, **faults):
        self.f = faults
        self.images = [{"id": 700 + k, "product_id": PID, "position": k, "src": f"https://cdn/x/{k}.jpg", "alt": f"a{k}",
                        "variant_ids": []} for k in range(1, 5)]
        self.variants = [9000 + i for i in range(n)]
        self.links = dict(links or {})
        self.deletes = []

    def snap(self):
        return copy.deepcopy((self.images, self.links))

    def rest_images(self):
        out = copy.deepcopy(self.images)
        for im in out:
            im["variant_ids"] = sorted(v for v, i in self.links.items() if i == im["id"]
                                       and not (self.f.get("rest_hides_link") and v == self.f["rest_hides_link"]))
        return out

    async def request(self, method, path, params=None, body=None, _retried=False):
        if method == "GET" and path == f"products/{PID}/images.json":
            if self.f.get("images_read_fails") or (self.f.get("readback_fails") and self.deletes):
                raise RuntimeError("read timeout")
            imgs = self.rest_images()
            if self.f.get("reorder_after") and self.deletes:
                for k, im in enumerate(reversed(imgs), 1):
                    im["position"] = k
            return {"images": imgs}
        if method == "DELETE" and path.startswith(f"products/{PID}/images/") and path.endswith(".json"):
            iid = int(path.rsplit("/", 1)[-1][:-5])
            self.deletes.append(iid)
            if self.f.get("delete_status"):
                raise _http_err(self.f["delete_status"])
            if self.f.get("delete_timeout") == "before":
                raise httpx.ReadTimeout("timed out")
            if not any(im["id"] == iid for im in self.images):
                raise _http_err(404)
            self.images = [im for im in self.images if im["id"] != iid and im["id"] != self.f.get("delete_also")]
            for k, im in enumerate(self.images, 1):
                im["position"] = k
            self.links = {v: i for v, i in self.links.items() if i != iid}
            if self.f.get("delete_timeout") == "after":
                raise httpx.ReadTimeout("timed out")
            return {}
        raise AssertionError(f"unexpected REST {method} {path} {body}")

    async def graphql(self, query, variables=None, _retried=False):
        if "query imageLinks" in query:
            if self.f.get("links_read_fails"):
                raise RuntimeError("read timeout")
            start = int(variables.get("after") or 0)
            page = self.variants[start:start + 100]
            more = start + 100 < len(self.variants)
            return {"product": {"variantsCount": {"count": len(self.variants)},
                                "variants": {"pageInfo": {"hasNextPage": more, "endCursor": str(start + 100) if more else None},
                                             "nodes": [{"id": f"gid://shopify/ProductVariant/{v}",
                                                        "image": ({"id": f"gid://shopify/ProductImage/{self.links[v]}"}
                                                                  if v in self.links else None)} for v in page]}}}
        raise AssertionError(f"unexpected GraphQL {query[:60]}")


def install(s):
    server._request = s.request
    server._graphql = s.graphql


def dele(**kw):
    kw.setdefault("product_id", PID)
    return asyncio.run(server.shopify_delete_product_image(server.DeleteProductImageInput(**kw)))


def ok_json(out):
    try:
        return json.loads(out)
    except Exception:
        return {}


print("refused before anything is deleted")

# D1. An image that is not on this product: refused, nothing deleted.
s = Store(); install(s); before = s.snap()
out = dele(image_id=999)
check("image not on the product: NOT DELETED, no DELETE", out.startswith("Error: NOT DELETED") and "999" in out
      and not s.deletes and s.snap() == before, out[:300])

# D2. An image linked to variants, no unlink_variants: refused, the variants named.
s = Store(links={9001: 702, 9003: 702}); install(s); before = s.snap()
out = dele(image_id=702)
check("linked image without unlink_variants: NOT DELETED, the 2 variants named", out.startswith("Error: NOT DELETED")
      and "9001" in out and "9003" in out and "unlink_variants" in out and not s.deletes and s.snap() == before, out[:300])

# D3. A link only GraphQL shows (variant 150 of a 160-variant product; REST misses it): still refused.
s = Store(n=160, links={9150: 703}, rest_hides_link=9150); install(s)
out = dele(image_id=703)
check("link past REST's view (variant 9150): NOT DELETED", out.startswith("Error: NOT DELETED") and "9150" in out
      and not s.deletes, out[:300])

# D4. The images cannot be read: refused.
s = Store(images_read_fails=True); install(s)
out = dele(image_id=701)
check("images unreadable: NOT DELETED", out.startswith("Error: NOT DELETED") and not s.deletes, out[:300])

# D5. The variant links cannot be read: refused (no proof that nothing is linked).
s = Store(links_read_fails=True); install(s)
out = dele(image_id=701)
check("variant links unreadable: NOT DELETED", out.startswith("Error: NOT DELETED") and not s.deletes, out[:300])

print("dry_run only reports")

# D6. dry_run on a deletable image: no DELETE, says it would delete it.
s = Store(); install(s); before = s.snap()
res = ok_json(dele(image_id=701, dry_run=True))
check("dry_run: no DELETE, would_delete, 4 -> 3", not s.deletes and s.snap() == before and res.get("dry_run") is True
      and res.get("would_delete") is True and res.get("images_before") == 4 and res.get("images_after") == 3, str(res)[:300])
# D7. dry_run on a linked image: no DELETE, says it would be refused and why.
s = Store(links={9002: 704}); install(s)
res = ok_json(dele(image_id=704, dry_run=True))
check("dry_run on a linked image: would be refused, the variant named", not s.deletes and res.get("would_delete") is False
      and 9002 in (res.get("linked_variants") or []), str(res)[:300])

print("the delete and its read-back")

# D8. A plain image: deleted, 4 -> 3, the 3 others unchanged.
s = Store(); install(s)
res = ok_json(dele(image_id=702))
check("delete: one DELETE of that image, 4 -> 3, others unchanged", s.deletes == [702] and res.get("deleted") == 702
      and res.get("images_before") == 4 and res.get("images_after") == 3 and res.get("others_unchanged") is True, str(res)[:300])
# D9. A linked image with unlink_variants: deleted, the unlinked variants reported.
s = Store(links={9001: 702}); install(s)
res = ok_json(dele(image_id=702, unlink_variants=True))
check("unlink_variants: deleted, variant 9001 reported unlinked", s.deletes == [702] and res.get("unlinked_variants") == [9001], str(res)[:300])
# D10. Shopify refuses the DELETE (422 / 403): NOT DELETED.
for code in (403, 422):
    s = Store(delete_status=code); install(s)
    out = dele(image_id=701)
    check(f"DELETE refused ({code}): NOT DELETED: Shopify refused", out.startswith("Error: NOT DELETED: Shopify refused"), out[:200])
# D11. A timeout after the delete landed: read back, reported as deleted (the answer lost), others unchanged.
s = Store(delete_timeout="after"); install(s)
out = dele(image_id=701)
check("timeout after landing: read back, reported deleted", "701" in out and ("deleted" in out.lower()) and "try again" not in out.lower()
      and not out.startswith("Error: NOT DELETED"), out[:300])
# D12. A timeout that did not land: the image is still there, NOT DELETED.
s = Store(delete_timeout="before"); install(s)
out = dele(image_id=701)
check("timeout, not landed: NOT DELETED (still there)", out.startswith("Error: NOT DELETED") and "still" in out, out[:300])
# D13. Shopify drops another image too: never reported as fine, the other image named.
s = Store(delete_also=703); install(s)
out = dele(image_id=701)
check("another image disappeared too: an error naming 703", out.startswith("Error") and "703" in out, out[:300])
# D14. The other images come back in another order: reported.
s = Store(reorder_after=True); install(s)
out = dele(image_id=701)
check("other images reordered: an error that says so", out.startswith("Error") and "order" in out.lower(), out[:300])
# D15. The read-back fails: UNKNOWN.
s = Store(readback_fails=True); install(s)
out = dele(image_id=701)
check("read-back fails: UNKNOWN", out.startswith("Error: UNKNOWN"), out[:300])

print()
print(f"{len(fouten)} failures" if fouten else "all probes passed")
sys.exit(1 if fouten else 0)
