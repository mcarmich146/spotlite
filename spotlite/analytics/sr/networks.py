"""Inference-only RGB networks for the official SwinIR-S and Real-ESRGAN checkpoints.

The module hierarchy follows the published state dictionaries. No upstream Python
code or serialized model objects are loaded. Input tensors are padded BCHW RGB
floats. SwinIR uses 8×8 windows and RealESRGAN_x2plus needs even dimensions.
"""
from collections import OrderedDict
import os
from time import perf_counter

import torch
from torch import nn
from torch.nn import functional as F


def _conv(in_channels, out_channels):
    return nn.Conv2d(in_channels, out_channels, 3, padding=1)


# RRDBNet, as used by xinntao/Real-ESRGAN's x2plus and x4plus releases.
class _DenseBlock(nn.Module):
    def __init__(self):
        super().__init__()
        self.fast = True
        for i in range(5):
            self.add_module(f"conv{i + 1}", _conv(64 + 32 * i, 32 if i < 4 else 64))

    def forward(self, x):
        inputs = x
        fast = self.fast and not torch.is_grad_enabled()
        for conv in (self.conv1, self.conv2, self.conv3, self.conv4):
            # The fresh convolution result is never shared with the skip path.
            output = F.leaky_relu(conv(inputs), negative_slope=0.2, inplace=fast)
            inputs = torch.cat((inputs, output), dim=1)
        residual = self.conv5(inputs)
        return torch.add(x, residual, alpha=0.2) if fast else x + 0.2 * residual


class _RRDB(nn.Module):
    def __init__(self):
        super().__init__()
        self.fast = True
        self.rdb1 = _DenseBlock()
        self.rdb2 = _DenseBlock()
        self.rdb3 = _DenseBlock()

    def forward(self, x):
        residual = self.rdb3(self.rdb2(self.rdb1(x)))
        if self.fast and not torch.is_grad_enabled():
            return torch.add(x, residual, alpha=0.2)
        return x + 0.2 * residual


class _RealESRGAN(nn.Module):
    def __init__(self, scale):
        super().__init__()
        self.scale = scale
        self.fast = True
        self.conv_first = _conv(12 if scale == 2 else 3, 64)
        self.body = nn.Sequential(*(_RRDB() for _ in range(23)))
        self.conv_body = _conv(64, 64)
        self.conv_up1 = _conv(64, 64)
        self.conv_up2 = _conv(64, 64)
        self.conv_hr = _conv(64, 64)
        self.conv_last = _conv(64, 3)

    def forward(self, rgb):
        fast = self.fast and not torch.is_grad_enabled()
        features = self.conv_first(F.pixel_unshuffle(rgb, 2) if self.scale == 2 else rgb)
        x = features + self.conv_body(self.body(features))
        for conv in (self.conv_up1, self.conv_up2):
            upscaled = F.interpolate(x, scale_factor=2, mode="nearest")
            x = F.leaky_relu(conv(upscaled), negative_slope=0.2, inplace=fast)
            del upscaled
        return self.conv_last(F.leaky_relu(self.conv_hr(x), negative_slope=0.2, inplace=fast))


# JingyunLiang/SwinIR, lightweight 002 DIV2K models. Treat image patches as
# channels-last tensors between convolutions. Each of six heads handles ten features.
_WIDTH = 60
_HEADS = 6
_WINDOW = 8
_SHIFT = _WINDOW // 2
_TOKENS = _WINDOW**2


def _windows(x):
    """BHWC -> (batch * windows, pixels per window, channels)."""
    b, h, w, c = x.shape
    grid = x.reshape(b, h // _WINDOW, _WINDOW, w // _WINDOW, _WINDOW, c)
    return grid.transpose(2, 3).reshape(-1, _TOKENS, c)


def _merge(windows, shape):
    b, h, w, c = shape
    grid = windows.reshape(b, h // _WINDOW, w // _WINDOW, _WINDOW, _WINDOW, c)
    return grid.transpose(2, 3).reshape(shape)


def _shift_mask(h, w, data):
    """Block attention between pixels that wrap across a tile's outer edges."""
    row = torch.arange(h) >= h - _SHIFT
    col = torch.arange(w) >= w - _SHIFT
    regions = 2 * row[:, None] + col[None, :]
    regions = _windows(regions[None, :, :, None])
    crossed_edge = regions != regions.transpose(1, 2)
    return (-100.0 * crossed_edge[:, None]).to(data)


def _position_index():
    coords = torch.arange(_TOKENS)
    encoded = (coords // _WINDOW) * (2 * _WINDOW - 1) + coords % _WINDOW
    return (encoded[:, None] - encoded[None, :] + 2 * _WINDOW * (_WINDOW - 1)).flatten()


class _WindowPlan:
    """One tile shape per model. No image pixels are retained between calls."""

    def __init__(self, rgb):
        b, _, h, w = rgb.shape
        self.key = (rgb.shape, rgb.device, rgb.dtype)
        self.mask = None
        # Shifted windows have exactly four different edge patterns: interior,
        # rightmost column, bottom row and corner. Group equal patterns to use
        # only four additive biases instead of one 6×64×64 tensor per window.
        rows, cols = h // _WINDOW, w // _WINDOW
        y, x = torch.arange(rows), torch.arange(cols)
        kinds = 2 * (y[:, None] == rows - 1) + (x[None, :] == cols - 1)
        self.patterns = _shift_mask(2 * _WINDOW, 2 * _WINDOW, rgb)
        self.kinds = kinds.flatten().to(rgb.device)
        kinds = kinds.flatten().repeat(b)
        order = kinds.argsort()
        self.groups = [(i, n) for i, n in enumerate(kinds.bincount(minlength=4).tolist()) if n]
        self.order = order.to(rgb.device)
        self.inverse = order.argsort().to(rgb.device)

    def additive_mask(self):
        if self.mask is None:
            # Expand on the target device only for the manual implementation.
            self.mask = self.patterns.index_select(0, self.kinds)
        return self.mask


def _manual(qkv, bias, plan):
    q, k, v = qkv.permute(2, 0, 3, 1, 4).unbind()
    scores = (q * (_WIDTH // _HEADS)**-0.5) @ k.transpose(-1, -2)
    scores.add_(bias[0])
    if plan is not None:
        mask = plan.additive_mask()
        # Batch members have identical edge masks. Broadcast instead of copying.
        if len(scores) == len(mask):
            scores.add_(mask)
        else:
            scores.view(-1, mask.size(0), _HEADS, _TOKENS, _TOKENS).add_(mask)
    return scores.softmax(dim=-1) @ v


def _sdpa(qkv, bias, plan):
    def attend(windows, pattern):
        q, k, v = windows.permute(2, 0, 3, 1, 4).unbind()
        return F.scaled_dot_product_attention(q, k, v, attn_mask=bias[pattern:pattern+1])

    if plan is None:
        return attend(qkv, 0)
    grouped = qkv.index_select(0, plan.order)
    chunks = grouped.split([n for _, n in plan.groups])
    mixed = [attend(part, i) for part, (i, _) in zip(chunks, plan.groups)]
    return torch.cat(mixed).index_select(0, plan.inverse)


# There is one inference worker. Store only the chosen function per precision
# and shift type, never references to the timing inputs or a model.
_MPS_KERNELS = {}
_UNSUPPORTED = set()


def _choose_mps(qkv, bias, plan):
    """Use the native kernel only if it agrees with manual attention and wins."""
    expected = _manual(qkv, bias, plan)
    actual = _sdpa(qkv, bias, plan)
    tol = 0.005 if qkv.dtype == torch.float16 else 0.00002
    if not torch.allclose(actual, expected, atol=tol, rtol=tol):
        return _manual
    del actual, expected
    times = {_manual: 0., _sdpa: 0.}
    torch.mps.synchronize()
    for fn in (_manual, _sdpa, _sdpa, _manual):
        start = perf_counter()
        fn(qkv, bias, plan)
        torch.mps.synchronize()
        times[fn] += perf_counter() - start
    return min(times, key=times.get)


class _Attention(nn.Module):
    def __init__(self):
        super().__init__()
        self.qkv = nn.Linear(_WIDTH, 3 * _WIDTH)
        self.proj = nn.Linear(_WIDTH, _WIDTH)
        self.relative_position_bias_table = nn.Parameter(torch.zeros((2 * _WINDOW - 1)**2, _HEADS))
        self.register_buffer("position_index", _position_index(), persistent=False)
        self.register_buffer("_bias", None, persistent=False)
        self._bias_key = None
        self.mode = os.getenv("SPOTLITE_SR_ATTENTION", "auto").lower()

    def _load_from_state_dict(self, *args, **kwargs):
        self._bias = self._bias_key = None
        super()._load_from_state_dict(*args, **kwargs)

    def _apply(self, fn, recurse=True):
        # Never migrate an inference-derived tensor across precision changes.
        self._bias = self._bias_key = None
        return super()._apply(fn, recurse)

    def _position_bias(self, plan):
        table = self.relative_position_bias_table
        key = (plan is not None, table.device, table.dtype, None if table.is_inference() else table._version)
        cache = not self.training and not torch.is_grad_enabled()
        if cache and self._bias_key == key:
            return self._bias
        values = table.index_select(0, self.position_index)
        bias = values.view(_TOKENS, _TOKENS, _HEADS).permute(2, 0, 1).contiguous()[None]
        if plan is not None:
            bias = bias + plan.patterns
        if cache:
            self._bias, self._bias_key = bias, key
        return bias

    def forward(self, x, mask):
        qkv = self.qkv(x).view(-1, _TOKENS, 3, _HEADS, _WIDTH // _HEADS)
        bias = self._position_bias(mask)
        key = (qkv.device, qkv.dtype, mask is not None)
        fn = _manual if self.mode == "manual" or key in _UNSUPPORTED else _sdpa
        if fn is _sdpa and x.is_mps and self.mode != "sdpa":
            # Small precision probes and full production blocks can favour
            # different implementations. Measure each workload just once.
            workload = (*key, len(x) >= 1024)
            if workload not in _MPS_KERNELS and len(x) >= 256:
                try:
                    _MPS_KERNELS[workload] = _choose_mps(qkv, bias, mask)
                except (RuntimeError, NotImplementedError):
                    _UNSUPPORTED.add(key)
            # Skip the timing pass on small patches.
            fn = _MPS_KERNELS.get(workload, _manual)
        if fn is _sdpa:
            try:
                mixed = _sdpa(qkv, bias, mask)
            except (RuntimeError, NotImplementedError):
                # Some MPS builds lack SDPA for 10-channel heads and a bias.
                # Keep the rest of the model running on the GPU.
                _UNSUPPORTED.add(key)
                fn = _manual
        if fn is _manual:
            mixed = _manual(qkv, bias, mask)
        return self.proj(mixed.transpose(1, 2).reshape_as(x))


class _SwinBlock(nn.Module):
    def __init__(self, shifted):
        super().__init__()
        self.shifted = shifted
        self.norm1 = nn.LayerNorm(_WIDTH)
        self.attn = _Attention()
        self.norm2 = nn.LayerNorm(_WIDTH)
        self.mlp = nn.Sequential(OrderedDict([
            ("fc1", nn.Linear(_WIDTH, 2 * _WIDTH)),
            ("act", nn.GELU()),
            ("fc2", nn.Linear(2 * _WIDTH, _WIDTH)),
        ]))

    def forward(self, x, mask):
        normalized = self.norm1(x)
        if self.shifted:
            normalized = torch.roll(normalized, (-_SHIFT, -_SHIFT), dims=(1, 2))
        attention = self.attn(_windows(normalized), mask if self.shifted else None)
        updated = _merge(attention, x.shape)
        if self.shifted:
            updated = torch.roll(updated, (_SHIFT, _SHIFT), dims=(1, 2))
        x = x + updated
        return x + self.mlp(self.norm2(x))


class _SwinGroup(nn.Module):
    def __init__(self):
        super().__init__()
        self.residual_group = nn.Module()
        self.residual_group.blocks = nn.ModuleList(_SwinBlock(i % 2 == 1) for i in range(6))
        self.conv = _conv(_WIDTH, _WIDTH)

    def forward(self, x, mask):
        features = x
        for block in self.residual_group.blocks:
            features = block(features, mask)
        return x + self.conv(features.movedim(-1, 1)).movedim(1, -1)


class _SwinIR(nn.Module):
    def __init__(self, scale):
        super().__init__()
        mean = torch.tensor([0.4488, 0.4371, 0.4040]).view(1, 3, 1, 1)
        self.register_buffer("mean", mean, persistent=False)
        self._plan = None
        self.conv_first = _conv(3, _WIDTH)
        self.patch_embed = nn.Module()
        self.patch_embed.norm = nn.LayerNorm(_WIDTH)
        self.layers = nn.ModuleList(_SwinGroup() for _ in range(4))
        self.norm = nn.LayerNorm(_WIDTH)
        self.conv_after_body = _conv(_WIDTH, _WIDTH)
        self.upsample = nn.Sequential(_conv(_WIDTH, 3 * scale**2), nn.PixelShuffle(scale))

    def _apply(self, fn, recurse=True):
        self._plan = None
        return super()._apply(fn, recurse)

    def forward(self, rgb):
        h, w = rgb.shape[-2:]
        if h % _WINDOW or w % _WINDOW:
            raise ValueError("SwinIR tiles must be padded to multiples of 8.")
        if self._plan is None or self._plan.key != (rgb.shape, rgb.device, rgb.dtype):
            self._plan = _WindowPlan(rgb)
        mask = self._plan
        shallow = self.conv_first(rgb - self.mean)
        features = self.patch_embed.norm(shallow.movedim(1, -1))
        for layer in self.layers:
            features = layer(features, mask)
        deep = self.conv_after_body(self.norm(features).movedim(-1, 1))
        return self.upsample(shallow + deep) + self.mean


def set_reference_attention(net, enabled=True):
    """Select original attention or RRDB math for this model only, retaining weights."""
    mode = "manual" if enabled else os.getenv("SPOTLITE_SR_ATTENTION", "auto").lower()
    for module in net.modules():
        if isinstance(module, _Attention):
            module.mode = mode
        elif isinstance(module, (_RealESRGAN, _RRDB, _DenseBlock)):
            module.fast = not enabled
    return net


def build_network(method: str, scale: int) -> nn.Module:
    """Construct a network ready to receive the matching learned parameters."""
    if scale not in (2, 4):
        raise ValueError("Expected a 2× or 4× model.")
    if method == "swinir":
        return _SwinIR(scale).eval()
    if method == "realesrgan":
        return _RealESRGAN(scale).eval()
    raise ValueError("Unknown neural model.")
