import json
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

from spotlite import Settings, SatellogicClient
from spotlite.api.client import _SEARCH
from spotlite.api.delivery import _validated, _open, _save, download_selection
from spotlite.api.catalog import Item
from spotlite.errors import APIError, IncompleteSearch, ConfigurationError


class Response:
    def __init__(self, value=None, status=200, headers=None, binary=None):
        self.status_code = status
        self.headers = headers or {}
        self.data = binary if binary is not None else json.dumps(value).encode()
    def iter_content(self, *_):
        yield self.data
    def close(self):
        pass
    def __enter__(self):
        return self
    def __exit__(self,*_):
        self.close()


class Session:
    def __init__(self, *responses):
        self.responses = list(responses)
        self.calls = []
    def close(self):
        pass
    def request(self, method, url, **kwargs):
        self.calls.append((method,url,kwargs))
        return self.responses.pop(0)
    def get(self, url, **kwargs):
        return self.request("GET", url, **kwargs)


SETTINGS = Settings(key_id="test-only", key_secret="secret-only", contract_id="contract", auth_mode="key_secret")


def feature(id="tile1", outcome="acquisition", collection="quickview-visual"):
    return {"id":id, "collection":collection, "properties":{"satl:outcome_id":outcome,
            "datetime":"2026-01-02T10:00:00Z", "gsd":.7,"eo:cloud_cover":5},
            "geometry":None, "assets":{"analytic":{"href":"https://bucket.s3.amazonaws.com/a.tif?signature=private"}}}


def page(*rows, links=()):
    return {"type":"FeatureCollection","features":list(rows),"links":list(links)}


class APITests(unittest.TestCase):
    def test_config_and_repr(self):
        self.assertNotIn("secret-only", repr(SETTINGS))
        self.assertNotIn("contract", repr(SETTINGS))
        with self.assertRaises(ConfigurationError):
            SatellogicClient(Settings())

    def test_paginate_exact_outcome(self):
        sess=Session(Response(page(feature(),links=[{"rel":"next","href":"https://evil.test","headers":{"evil":"x"},"body":{"token":"p2"}}])),
                     Response(page(feature(),feature("tile2"))))
        with SatellogicClient(SETTINGS,session=sess) as client:
            items=client.outcome("acquisition")
        self.assertEqual([i.id for i in items],["tile1","tile2"])
        self.assertNotIn("signature",repr(items[0].metadata()))
        self.assertNotIn("signature",repr(items[0]))
        self.assertEqual(sess.calls[1][1],"https://api.satellogic.com"+_SEARCH)
        self.assertEqual(sess.calls[1][2]["headers"]["X-Satellogic-Contract-Id"],"contract")
        self.assertFalse(sess.calls[1][2]["allow_redirects"])
        self.assertFalse(sess.trust_env)
        self.assertEqual(sess.calls[0][2]["json"]["filter"],sess.calls[1][2]["json"]["filter"])

    def test_wrong_outcome_rejected(self):
        c=SatellogicClient(SETTINGS,session=Session(Response(page(feature(outcome="other")))))
        with self.assertRaises(APIError):
            c.outcome("acquisition")

    def test_changed_cursor(self):
        c=SatellogicClient(SETTINGS,session=Session(Response(page(feature(),links=[{"rel":"next","body":{"collections":["l1d-sr"]}}]))))
        with self.assertRaises(IncompleteSearch):
            c.outcome("acquisition")

    def test_missing_cursor_and_page_limit(self):
        for link in ({"rel":"next"}, {"rel":"next","body":{"token":"x"}}):
            c=SatellogicClient(SETTINGS,session=Session(Response(page(feature(),links=[link]))))
            with self.assertRaises(IncompleteSearch):
                c.outcome("acquisition",max_pages=1)

    def test_search_filters_redaction(self):
        sess=Session(Response(page(feature(),feature("tile2",collection="quickview-visual"))))
        c=SatellogicClient(SETTINGS,session=sess)
        rows=c.search(start="2026-01-01",end="2026-01-02",bbox=(-123,49,-122,50),
                      collection="quickview-visual",max_gsd=.8,max_cloud=6)
        self.assertEqual(len(rows),2)
        with self.assertRaises(ValueError):
            c.search(start="2026-01-01",end="2026-01-02",bbox=(-123,49,-122,50),max_gsd=.8)

    def test_oauth_refresh(self):
        s=Settings(key_id="i",key_secret="s",contract_id="c")
        sess=Session(Response({"access_token":"first","expires_in":3600}),Response({},401),
                     Response({"access_token":"second","expires_in":3600}),Response(page(feature())))
        c=SatellogicClient(s,session=sess)
        self.assertEqual(len(c.outcome("acquisition")),1)
        self.assertEqual(sess.calls[-1][2]["headers"]["authorizationToken"],"Bearer second")

    def test_retry_read_not_write(self):
        sess=Session(Response({},503),Response(page(feature())))
        c=SatellogicClient(SETTINGS,session=sess)
        c._transport._sleep=lambda _:None
        self.assertEqual(len(c.outcome("acquisition")),1)
        sess=Session(Response({},503))
        c=SatellogicClient(SETTINGS,session=sess)
        with self.assertRaises(APIError):
            c.create_order({"type":"Feature"})
        self.assertEqual(len(sess.calls),0)
        with self.assertRaises(APIError):
            c.create_order({"type":"Feature"},confirm=True)
        self.assertEqual(len(sess.calls),1)

    def test_order_rejection_identifies_fields_without_provider_values(self):
        private = "very-private-detail"
        for response, expected in (
            (Response({"detail":[{"loc":["body","properties","parameters","activity_outcome_id"],
                                  "msg":private, "input":{"geometry":private}}]}, 422), "activity_outcome_id"),
            (Response({"properties":{"parameters":{"processing_level":[private]}}}, 400), "processing_level"),
            (Response({"error":private}, 400), "Review access"),
            (Response(binary=b"x"*18000, status=400), "Review access"),
            (Response(binary=b"<html>", status=422), "Review access"),
        ):
            session = Session(response)
            with self.assertRaises(APIError) as caught:
                SatellogicClient(SETTINGS, session=session).create_order({"type":"Feature"}, confirm=True)
            self.assertIn(expected, str(caught.exception))
            self.assertNotIn(private, str(caught.exception))
            self.assertNotIn("geometry", str(caught.exception))
            self.assertEqual(len(session.calls), 1)

    def test_order_pagination(self):
        sess=Session(Response({"orders":[{"id":"1"}],"next":"/v2/orders?cursor=2"}),Response([{"id":"2"}]))
        c=SatellogicClient(SETTINGS,session=sess)
        self.assertEqual([i["id"] for i in c.list_orders()],["1","2"])
        self.assertEqual(sess.calls[1][2]["params"],[("cursor","2")])
        c=SatellogicClient(SETTINGS,session=Session(Response({"orders":[],"next":"https://evil.test/v2/orders?cursor=2"})))
        with self.assertRaises(IncompleteSearch):
            c.list_orders()

    def test_filtered_orders_fail_closed_on_ambiguous_or_changed_pages(self):
        for pages in (
            [{"orders": [], "next": "/v2/orders?activity_outcome_id=other&offset=10"}],
            [{"orders": [], "links": [{"rel":"next"}]}],
            [{"orders": [], "next": "/v2/orders?offset=1&offset=2"}],
            [{"orders": [{"order_id":"123"}], "next": "/v2/orders?offset=2"}],
            [{"orders": [{"order_id":"123"}], "next": "/v2/orders?offset=0"}],
            [{"orders": [], "next": "/v2/orders?offset=1&status=closed"}],
            [{"orders": [], "next": "/v2/orders?offset=1&limit=1"}],
            [{"orders": [{"order_id":"012"}], "count":2, "next":"/v2/orders?offset=1"},
             {"orders": [{"order_id":"012"}], "count":2}],
            [{"orders": [{"order_id":None}]}],
            [{"orders": [], "count": 5, "next":"/v2/orders?offset=1"}, []],
            [{"orders": [{}]*100}],
            [[{}]*100],
        ):
            session = Session(*(Response(p) for p in pages))
            with self.assertRaises(IncompleteSearch):
                SatellogicClient(SETTINGS, session=session).list_orders(outcome_id="capture")
        first = {"order_id":"123"}
        session = Session(Response({"orders":[first],"next":"/v2/orders?offset=1"}), Response({"orders":[]}))
        self.assertEqual(SatellogicClient(SETTINGS, session=session).list_orders(outcome_id="capture"), [first])
        self.assertIn(("limit","100"), session.calls[1][2]["params"])
        self.assertIn(("activity_outcome_id","capture"), session.calls[1][2]["params"])

    def test_download_must_reselect(self):
        c=SatellogicClient(SETTINGS,session=Session(Response(page(feature()))))
        with self.assertRaises(APIError):
            c.download_tiles("acquisition",["different"],"/tmp/not-created")

    def test_host_validation(self):
        for url in ("http://api.satellogic.com/assets/x","https://api.satellogic.com.evil.com/assets/x",
                    "https://127.0.0.1/a","https://user@bucket.s3.amazonaws.com/a",
                    "https://api.satellogic.com/v2/orders","https://api.satellogic.com/assets/%2e%2e/a",
                    "https://bucket.s3.amazonaws.com:81/a"):
            with self.subTest(url=url), self.assertRaises(APIError):
                _validated(url)
        self.assertEqual(_validated("https://api.satellogic.com/assets/c/i/a"),"api.satellogic.com")

    def test_redirect_has_no_credentials(self):
        c=SatellogicClient(SETTINGS,session=Session())
        x=Session(Response(status=302,headers={"Location":"https://bucket.s3.amazonaws.com/a"}))
        y=Session(Response(binary=b"II*\0data"))
        with patch("spotlite.api.delivery.requests.Session",side_effect=[x,y]):
            with _open(c._transport,"https://api.satellogic.com/assets/c/i/a",None):
                pass
        self.assertIn("authorizationToken",x.calls[0][2]["headers"])
        self.assertEqual(y.calls[0][2]["headers"],{})
        self.assertFalse(y.trust_env)

    def test_download_atomic_budget_and_magic(self):
        item=Item.parse(feature(),"quickview-visual")
        c=SatellogicClient(SETTINGS,session=Session())
        for content,budget in [(b"not-tif",100),(b"II*\0"+"a".encode()*100,10)]:
            with tempfile.TemporaryDirectory() as temp, patch("spotlite.api.delivery.requests.Session",return_value=Session(Response(binary=content))):
                with self.assertRaises(APIError):
                    download_selection(c._transport,[item],Path(temp),contract=None,max_bytes=budget)
                self.assertEqual(list(Path(temp).iterdir()),[])
        with tempfile.TemporaryDirectory() as temp, patch("spotlite.api.delivery.requests.Session",return_value=Session(Response(binary=b"II*\0data"))):
            paths=download_selection(c._transport,[item],Path(temp),contract=None,max_bytes=100)
            self.assertEqual(paths[0].read_bytes(),b"II*\0data")
            self.assertEqual(paths[0].stat().st_mode & 0o777,0o600)


if __name__ == "__main__":
    unittest.main()
