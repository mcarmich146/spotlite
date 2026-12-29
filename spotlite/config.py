"""Explicit environment configuration; no implicit discovery of other projects."""
from dataclasses import dataclass, field
import os
import stat
from pathlib import Path
from typing import Mapping

from .errors import ConfigurationError


_NAMES = frozenset({
    "SATELLOGIC_KEY_ID", "SATELLOGIC_KEY_SECRET", "SATELLOGIC_BEARER_TOKEN",
    "SATELLOGIC_AUTH_MODE", "SATELLOGIC_CONTRACT_ID", "OPENAI_API_KEY", "OPENAI_MODEL",
    "SPOTLITE_CACHE_DIR", "SPOTLITE_DEVICE",
})
_FILE_LIMIT = 128 * 1024


def read_env_file(path, *, env=None):
    """Read only Spotlite keys. Never execute, expand or export file contents."""
    source = os.environ if env is None else env
    values = {k: source[k] for k in _NAMES if k in source}
    if path is None:
        return values
    try:
        p = Path(path).expanduser()
        if p.is_symlink() or not p.is_file():
            raise ValueError()
        flags = os.O_RDONLY | getattr(os, "O_NOFOLLOW", 0) | getattr(os, "O_NONBLOCK", 0)
        with os.fdopen(os.open(p, flags), "rb") as stream:
            meta = os.fstat(stream.fileno())
            if not stat.S_ISREG(meta.st_mode) or meta.st_size > _FILE_LIMIT:
                raise ValueError()
            content = stream.read(_FILE_LIMIT + 1)
        if len(content) > _FILE_LIMIT or b"\x00" in content:
            raise ValueError()
        lines = content.decode("utf-8-sig").splitlines()
    except (OSError, ValueError, RuntimeError):
        raise ConfigurationError("Choose a readable, regular UTF-8 configuration file up to 128 KiB.") from None
    for line in lines:
        name, sep, value = line.partition("=")
        key = name.strip().removeprefix("export ").strip()
        if not sep or key not in _NAMES or key in values:
            continue
        value = value.strip()
        if len(value) >= 2 and value[0] in ("'", '"') and value[0] == value[-1]:
            value = value[1:-1]
        values[key] = value
    return values


@dataclass(frozen=True)
class Settings:
    key_id: str = field(default="", repr=False)
    key_secret: str = field(default="", repr=False)
    bearer_token: str = field(default="", repr=False)
    contract_id: str = field(default="", repr=False)
    auth_mode: str = "oauth"
    openai_api_key: str = field(default="", repr=False)
    openai_model: str = "gpt-4.1-mini"
    cache_dir: Path = Path("runtime/cache")
    device: str = "auto"

    @classmethod
    def from_env(cls, env: Mapping[str, str] | None = None):
        e = os.environ if env is None else env
        return cls(
            key_id=e.get("SATELLOGIC_KEY_ID", ""),
            key_secret=e.get("SATELLOGIC_KEY_SECRET", ""),
            bearer_token=e.get("SATELLOGIC_BEARER_TOKEN", ""),
            contract_id=e.get("SATELLOGIC_CONTRACT_ID", ""),
            auth_mode=e.get("SATELLOGIC_AUTH_MODE", "oauth"),
            openai_api_key=e.get("OPENAI_API_KEY", ""),
            openai_model=e.get("OPENAI_MODEL", "gpt-4.1-mini"),
            cache_dir=Path(e.get("SPOTLITE_CACHE_DIR", "runtime/cache")),
            device=e.get("SPOTLITE_DEVICE", "auto"),
        )

    @classmethod
    def from_env_file(cls, path: str | Path, *, env: Mapping[str, str] | None = None):
        """Load one explicit .env file. Existing environment settings take precedence."""
        return cls.from_env(read_env_file(path, env=env))

    def validate_api(self):
        if self.auth_mode not in {"oauth", "bearer", "key_secret", "client_credentials_plain"}:
            raise ConfigurationError("Unsupported SATELLOGIC_AUTH_MODE.")
        if not self.contract_id:
            raise ConfigurationError("Set SATELLOGIC_CONTRACT_ID.")
        credentials = [self.contract_id]
        if self.auth_mode == "bearer":
            credentials.append(self.bearer_token)
        else:
            credentials.extend([self.key_id, self.key_secret])
        if any(not value or any(ord(c) < 32 or ord(c) > 126 for c in value) for value in credentials):
            raise ConfigurationError("Set valid Satellogic credentials for the chosen authentication mode.")
