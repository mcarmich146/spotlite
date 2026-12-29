"""Local inference with fixed, hash-verified public weights and no executable model downloads."""
from collections import OrderedDict
from dataclasses import dataclass
from threading import Lock
from time import monotonic
from hashlib import file_digest
import os
from pathlib import Path
from tempfile import NamedTemporaryFile
from urllib.parse import urlsplit, urljoin
from contextlib import contextmanager

import numpy as np
from ...imagery.codecs import resize
import requests

WEIGHTS = Path(os.environ.get("SPOTLITE_CACHE_DIR", "runtime/cache")) / "weights"


from ...errors import AnalyticsError


class ModelError(AnalyticsError):
    """An error safe to show in the local viewer."""


@dataclass(frozen=True)
class Checkpoint:
    file: str
    digest: str
    release: str
    mirror: str

    @property
    def urls(self):
        return (f"https://github.com/{self.release}/{self.file}",
                f"https://huggingface.co/{self.mirror}/resolve/main/{self.file}")


SWIN = "JingyunLiang/SwinIR/releases/download/v0.0"
REAL = "xinntao/Real-ESRGAN/releases/download"
CHECKPOINTS = {
    ("swinir", 2): Checkpoint("002_lightweightSR_DIV2K_s64w8_SwinIR-S_x2.pth",
        "193b229909ca89cd8b55de9c9e7fce146ae759d59dfcd78d8feb9dd1d6fa0fd7", SWIN, "deepinv/swinir"),
    ("swinir", 4): Checkpoint("002_lightweightSR_DIV2K_s64w8_SwinIR-S_x4.pth",
        "09fad24e32ae62722e1a055efde9921328f4137981bab0a42a4a3a806306c58e", SWIN, "deepinv/swinir"),
    ("realesrgan", 2): Checkpoint("RealESRGAN_x2plus.pth",
        "49fafd45f8fd7aa8d31ab2a22d14d91b536c34494a5cfe31eb5d89c2fa266abb",
        REAL + "/v0.2.1", "Rennart/realesrgan-x2"),
    ("realesrgan", 4): Checkpoint("RealESRGAN_x4plus.pth",
        "4fa0d38905f75ac06eb49a7951b426670021be3018265fd191d2125df9d682f1",
        REAL + "/v0.1.0", "amd/realesrgan-x4plus"),
}


def verified(file, checkpoint):
    with file.open("rb") as handle:
        return file_digest(handle, "sha256").hexdigest() == checkpoint.digest


@contextmanager
def _checkpoint_response(session, url):
    # The published release URL/mirror and storage redirects never receive credentials.
    for _ in range(6):
        parsed=urlsplit(url)
        host=parsed.hostname or ""
        allowed=(host in {"github.com","huggingface.co","release-assets.githubusercontent.com",
                        "objects.githubusercontent.com","cdn-lfs.huggingface.co"}
                 or host.endswith((".hf.co",".huggingface.co",".amazonaws.com")))
        if parsed.scheme!="https" or not allowed or parsed.username or parsed.password or parsed.port not in (None,443):
            raise ModelError("Unapproved checkpoint download location.")
        with session.get(url,stream=True,timeout=(10,45),allow_redirects=False) as response:
            if response.status_code in (301,302,303,307,308):
                if not response.headers.get("Location"):
                    raise ModelError("Invalid checkpoint redirect.")
                url=urljoin(url,response.headers["Location"])
                continue
            yield response
            return
    raise ModelError("Checkpoint download exceeded redirect limit.")


def weights(checkpoint, progress, *, allow_download=True, weights_dir=None):
    WEIGHTS = Path(weights_dir) if weights_dir is not None else Path(os.environ.get("SPOTLITE_CACHE_DIR", "runtime/cache")) / "weights"
    WEIGHTS.mkdir(parents=True, exist_ok=True, mode=0o700)
    dest = WEIGHTS / checkpoint.file
    if dest.is_file() and not dest.is_symlink() and verified(dest, checkpoint):
        return dest
    if not allow_download:
        raise ModelError("Verified model weights are not installed yet.")
    progress("Downloading " + checkpoint.file)
    invalid = False
    with requests.Session() as session:
        session.trust_env = False
        for url in checkpoint.urls:
            temp = None
            try:
                with _checkpoint_response(session, url) as reply:
                    reply.raise_for_status()
                    with NamedTemporaryFile(dir=WEIGHTS, delete=False) as f:
                        temp = Path(f.name)
                        for block in reply.iter_content(1024**2):
                            if f.tell() + len(block) > 100*1024**2:
                                raise ModelError("Unexpected model download size.")
                            f.write(block)
                            progress(f"Downloading weights · {f.tell()/1e6:.1f} MB")
                if not verified(temp, checkpoint):
                    invalid = True
                    continue
                temp.replace(dest)
                return dest
            except requests.RequestException:
                continue
            finally:
                if temp:
                    temp.unlink(missing_ok=True)
    if invalid:
        raise ModelError("Model integrity check failed. No unverified weights were loaded.")
    raise ModelError("Could not download model weights. Check your connection and retry.")


def available_device():
    import torch
    requested = os.getenv("SPOTLITE_DEVICE", "auto")
    if requested == "cpu":
        return "cpu"
    if requested not in ("auto", "mps", "cuda"):
        raise ModelError("Unknown SPOTLITE_DEVICE.")
    if requested in ("auto", "mps") and torch.backends.mps.is_available():
        return "mps"
    if requested in ("auto", "cuda") and torch.cuda.is_available():
        return "cuda"
    if requested != "auto":
        raise ModelError("Requested accelerator is unavailable.")
    return "cpu"


class Lanczos:
    name = "Lanczos"
    device = "cpu"

    def __init__(self, scale):
        self.scale = scale

    def enhance(self, rgb):
        h,w = rgb.shape[:2]
        return resize(rgb,(w*self.scale, h*self.scale), "lanczos")


class Neural:
    """A verified, resident network. No input pixels or job callbacks are retained."""

    def __init__(self, method, scale, file, progress, mode="original"):
        import torch
        from .networks import build_network, set_reference_attention
        self.name = {"swinir": "SwinIR-S", "realesrgan": "Real-ESRGAN+"}[method]
        self.method, self.scale, self.mode = method, scale, mode
        self.device = available_device()
        self.precision = "fp32"
        self.tuned = False
        self.half_net = None
        self.failed_step = None
        progress(f"Loading {self.name} {scale}× · {self.device.upper()}")
        self.net = build_network(method, scale)
        if mode == "original":
            set_reference_attention(self.net)
        try:
            # Verify exactly the bytes being deserialized (no path swap between checks).
            from io import BytesIO
            from hashlib import sha256
            with file.open("rb") as handle:
                payload = handle.read(100 * 1024**2 + 1)
            if len(payload) > 100 * 1024**2 or sha256(payload).hexdigest() != CHECKPOINTS[method, scale].digest:
                raise ModelError("Model integrity check failed.")
            state = torch.load(BytesIO(payload), map_location="cpu", weights_only=True)
            state = state.get("params_ema", state.get("params", state))
            state = {key: v for key, v in state.items()
                     if not key.endswith((".attn_mask", ".relative_position_index"))}
            self.net.load_state_dict(state, strict=True)
        except (RuntimeError, KeyError, TypeError, AttributeError, ValueError) as exc:
            raise ModelError(f"Incompatible weights for {self.name} {scale}×.") from exc
        self.net.eval()
        try:
            self.net.to(self.device)
        except RuntimeError:
            if self.device != "mps":
                raise
            progress("Apple GPU unavailable at model load. Continuing on CPU.")
            self.net.cpu()
            self.device = "cpu"

    @property
    def step(self):
        if self.mode == "original":
            return 128
        if self.failed_step:
            return self.failed_step
        if self.device != "mps":
            return 256
        # Keep the deepest feature maps of the 4x RRDB network bounded.
        return 384 if self.method == "realesrgan" and self.scale == 2 else 256

    @property
    def margin(self):
        return 48 if self.mode == "fast" and self.method == "realesrgan" and self.scale == 2 else 32

    def reduce_step(self):
        if self.device != "mps" or self.step <= 128:
            return False
        self.failed_step = 128 if self.step <= 256 else 256
        import torch
        torch.mps.empty_cache()
        return True

    def _predict(self, rgb, half=False):
        import torch
        h, w = rgb.shape[:2]
        padded = rgb if h % 8 == w % 8 == 0 else np.pad(
            rgb, ((0, -h % 8), (0, -w % 8), (0, 0)), mode="symmetric")
        tensor = torch.from_numpy(padded).permute(2, 0, 1).unsqueeze(0)
        net = self.half_net if half else self.net
        if self.mode == "original":
            tensor = tensor.float().div_(255).to(self.device)
        else:
            dtype = torch.float16 if half else torch.float32
            tensor = tensor.to(device=self.device, dtype=dtype).div_(255)
        pixels = net(tensor)[0, :, :h*self.scale, :w*self.scale].permute(1, 2, 0)
        # One synchronized readback. Test finite values before clipping so +/-inf
        # cannot become apparently valid black/white pixels.
        values = pixels.cpu().float().numpy()
        if not np.isfinite(values).all():
            raise ModelError("The network returned non-finite pixels. Retry at original precision.")
        return np.rint(np.clip(values, 0, 1) * 255).astype(np.uint8)

    @staticmethod
    def _accept_half(reference, candidate, seconds32, seconds16):
        if candidate.shape != reference.shape or seconds16 >= seconds32 * .95:
            return False
        delta = np.abs(candidate.astype(np.int16) - reference)
        return bool(delta.mean() <= .5 and np.percentile(delta, 99.9) <= 4 and delta.max() <= 16)

    def _calibrate(self, rgb):
        """Only select FP16 if it is both faster and close to FP32 on real pixels."""
        import copy
        # A partly covered grid cell may have a completely empty top-left
        # corner. Pick real contrast before making a session-wide decision.
        h, w = rgb.shape[:2]
        choices = [rgb[y:y+128, x:x+128] for y in (0, (h-128)//2, h-128)
                   for x in (0, (w-128)//2, w-128)]
        def detail(patch):
            sample = patch[::4, ::4]
            return sample.std(axis=(0, 1)).mean() if np.count_nonzero(sample) > sample.size * .9 else 0
        patch = max(choices, key=detail)
        if detail(patch) < 2:
            return
        self.tuned = True
        patch = np.ascontiguousarray(patch)
        try:
            self._predict(patch)  # Compile shape-specific GPU kernels first.
            self.half_net = copy.deepcopy(self.net).half()
            self._predict(patch, True)
            timings = [[], []]
            outputs = [None, None]
            for index in (0, 1, 1, 0):
                start = monotonic()
                outputs[index] = self._predict(patch, bool(index))
                timings[index].append(monotonic() - start)
            if self._accept_half(*outputs, *map(min, timings)):
                self.precision = "fp16"
        except (RuntimeError, NotImplementedError, ModelError):
            # Unsupported half kernels should never force a working GPU onto CPU.
            self.precision = "fp32"
        finally:
            if self.precision != "fp16":
                self.half_net = None

    def enhance(self, rgb):
        import torch
        with torch.inference_mode():
            if (self.mode == "fast" and self.device == "mps" and not self.tuned
                    and min(rgb.shape[:2]) >= 128 and os.getenv("SPOTLITE_SR_PRECISION") != "fp32"):
                self._calibrate(rgb)
            if self.precision == "fp16":
                try:
                    return self._predict(rgb, True)
                except (RuntimeError, NotImplementedError, ModelError):
                    self.precision, self.half_net = "fp32", None
            return self._predict(rgb)


# The lab admits a single inference job. Preloading can run on another thread
# during archive I/O, so share verification and construction under one lock.
_RESIDENT = OrderedDict()
_MODEL_LOCK = Lock()
_MAX_RESIDENT = 2


def _signature(path):
    try:
        info = path.stat()
        return info.st_dev, info.st_ino, info.st_size, info.st_mtime_ns, info.st_ctime_ns
    except FileNotFoundError:
        return None


def load_model(method, scale, progress, mode="fast", *, allow_download=True, weights_dir=None):
    WEIGHTS = Path(weights_dir) if weights_dir is not None else Path(os.environ.get("SPOTLITE_CACHE_DIR", "runtime/cache")) / "weights"
    if scale not in (2, 4):
        raise ModelError("Choose 2× or 4×.")
    if method == "lanczos":
        return Lanczos(scale)
    if (method, scale) not in CHECKPOINTS or mode not in ("fast", "original"):
        raise ModelError("Unknown enhancement method or mode.")
    checkpoint = CHECKPOINTS[method, scale]
    path = WEIGHTS / checkpoint.file
    key = (method, scale, mode, available_device(), path, checkpoint.digest)
    with _MODEL_LOCK:
        cached = _RESIDENT.get(key)
        if cached and cached[0] == _signature(path) and cached[1].device == key[3]:
            _RESIDENT.move_to_end(key)
            progress(f"Reusing {cached[1].name} {scale}× · {key[3].upper()}")
            return cached[1]
        _RESIDENT.pop(key, None)
        file = weights(checkpoint, progress, allow_download=allow_download, weights_dir=WEIGHTS)
        signature = _signature(file)
        if signature is None:
            raise ModelError("Model weights disappeared. Retry the download.")
        while len(_RESIDENT) >= _MAX_RESIDENT:
            _RESIDENT.popitem(last=False)
        model = Neural(method, scale, file, progress, mode)
        if signature != _signature(file):
            raise ModelError("Model file changed while loading. Try again.")
        if model.device == key[3]:
            _RESIDENT[key] = (signature, model)
        return model


def preload(methods, scale, mode):
    """Prepare only already-downloaded weights. A failure cannot block the source."""
    if available_device() != "mps":
        return
    for method in dict.fromkeys(methods):
        checkpoint = CHECKPOINTS.get((method, scale))
        if checkpoint and (WEIGHTS / checkpoint.file).is_file():
            try:
                load_model(method, scale, lambda message: None, mode, allow_download=False)
            except (ModelError, RuntimeError, OSError):
                # The foreground enhancement will report a useful error or retry.
                continue
