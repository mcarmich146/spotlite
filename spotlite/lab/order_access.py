"""Private per-launch entry for the local order screen. No provider secrets."""
from contextlib import contextmanager
import os
from pathlib import Path
import tempfile


@contextmanager
def private_launch(workspace, port, *, show_l1c=False):
    """Open the Lab with a fragment, keeping the capability out of URLs sent to HTTP servers."""
    if not workspace.configured:
        yield None
        return
    if type(port) is not int or not 1024 <= port <= 65535:
        raise ValueError("Invalid port.")
    folder = workspace.root
    if folder.resolve() != folder or folder.stat().st_mode & 0o077:
        # Existing shared folders cannot safely hold an owner-only shortcut.
        raise ValueError("Use a private L1C workspace directory with mode 700.")
    path = folder / f"open-{port}.html"
    page = "l1c" if show_l1c else "lab"
    url = f"http://127.0.0.1:{port}/#{page}/open/{workspace._launch_key}"
    html = ('<!doctype html><meta charset="utf-8"><meta name="referrer" content="no-referrer">'
            f'<meta http-equiv="refresh" content="0;url={url}"><title>Open Spotlite Lab</title>'
            f'<a href="{url}">Open this private Spotlite Lab session</a>')
    tmp = None
    try:
        with tempfile.NamedTemporaryFile("w", dir=folder, encoding="utf-8", delete=False) as f:
            tmp = Path(f.name)
            f.write(html)
            identity = os.fstat(f.fileno())
        os.replace(tmp, path)
        try:
            yield path
        finally:
            try:
                if os.path.samestat(identity, path.lstat()):
                    path.unlink()
            except FileNotFoundError:
                pass
    finally:
        if tmp is not None:
            tmp.unlink(missing_ok=True)
