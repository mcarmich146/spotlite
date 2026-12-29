"""No network downloads; exercise all architecture output shapes if torch installed."""
import importlib.util
import unittest

@unittest.skipUnless(importlib.util.find_spec("torch"), "install [sr] for neural tests")
class NeuralTests(unittest.TestCase):
    def test_shapes(self):
        import torch
        from spotlite.analytics.sr.networks import build_network
        torch.set_num_threads(1)
        with torch.inference_mode():
            for method in ("swinir","realesrgan"):
                for scale in (2,4):
                    with self.subTest(method=method,scale=scale):
                        x=torch.rand(1,3,8,8)
                        y=build_network(method,scale)(x)
                        self.assertEqual(tuple(y.shape),(1,3,8*scale,8*scale))
                        self.assertTrue(torch.isfinite(y).all())
