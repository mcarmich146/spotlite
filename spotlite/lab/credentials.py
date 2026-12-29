"""Interactive, local-only initialization of the project's ignored .env."""
from getpass import getpass
import os
from pathlib import Path
import sys

from ..config import Settings
from ..errors import ConfigurationError


def initialize(root, prompt=getpass):
    """Add absent Spotlite settings without overwriting any existing credential."""
    root = Path(root).resolve()
    path = root / ".env"
    existing = None
    if path.is_symlink():
        raise ConfigurationError("Use an owner-only Spotlite .env file.")
    if path.exists():
        existing = path.stat()
        if (not path.is_file() or existing.st_size > 128*1024 or existing.st_mode & 0o077
                or existing.st_nlink != 1 or existing.st_uid != os.getuid()):
            raise ConfigurationError("Use a private, regular Spotlite .env file with mode 600.")
        defined = {line.partition("=")[0].strip().removeprefix("export ")
                   for line in path.read_text().splitlines() if "=" in line}
        if any(key.startswith(("SATELLOGIC_", "OPENAI_", "SPOTLITE_")) for key in defined):
            raise ConfigurationError("Spotlite settings already exist. Edit .env locally to change them.")
    template = root / ".env.example"
    if not template.is_file() or template.is_symlink():
        raise ConfigurationError("Run this from the Spotlite checkout with .env.example.")
    values = {}
    for key, label in (
        ("SATELLOGIC_KEY_ID", "Satellogic key ID"),
        ("SATELLOGIC_KEY_SECRET", "Satellogic key secret"),
        ("SATELLOGIC_CONTRACT_ID", "Default Satellogic contract ID"),
        ("OPENAI_API_KEY", "Optional OpenAI API key (Enter to skip)"),
    ):
        value = prompt(label + " › ").strip()
        if any(not 33 <= ord(c) <= 126 for c in value) or value.startswith(("'", '"')) or value.endswith(("'", '"')):
            raise ConfigurationError("Enter the raw value without spaces, line breaks or surrounding quotes.")
        values[key] = value
    Settings.from_env(values).validate_api()
    lines = []
    for line in template.read_text().splitlines():
        key = line.partition("=")[0]
        lines.append(key + "=" + values[key] if key in values else line)
    if existing is None:
        fd = os.open(path, os.O_CREAT | os.O_EXCL | os.O_WRONLY, 0o600)
    else:
        fd = os.open(path, os.O_APPEND | os.O_WRONLY | os.O_NOFOLLOW)
    with os.fdopen(fd, "a") as file:
        if existing is not None:
            now = os.fstat(file.fileno())
            if (not os.path.samestat(existing, now) or now.st_mtime_ns != existing.st_mtime_ns
                    or now.st_mode & 0o077 or now.st_nlink != 1):
                raise ConfigurationError("The local .env changed during setup.")
            lines.insert(0, "")
        file.write("\n".join(lines) + "\n")


def main():
    if not sys.stdin.isatty():
        raise SystemExit("Run the setup interactively in your Mac Terminal.")
    print("Add Spotlite settings to the private .env in this checkout. Input is hidden.")
    try:
        initialize(Path.cwd())
    except (ConfigurationError, OSError, EOFError, KeyboardInterrupt) as exc:
        raise SystemExit(str(exc) if isinstance(exc, ConfigurationError) else "Configuration cancelled or unavailable.") from None
    print("Saved the Spotlite .env for your account. Start with ./launch-lab --find-l1c-demo")


if __name__ == "__main__":
    main()
